#!/usr/bin/env python3
"""备份镜像分段写锁演练(单文件 Flask 版)。

场景:两台代理按左闭右开字节区间 [start, end) 对同一份备份镜像分段写入。
SQLite 持久化文件字节与锁表,语义如下:

* 领锁:区间与任何 active / grace 锁重叠即拒绝;无冲突则授予单调递增锁号。
* 释放:仅锁的持有代理可释放。
* 重启:进程启动时,所有 active 锁转入 grace(暂留 GRACE_SECONDS 秒),
  期间另一台代理领不走该区间;无冲突的领锁与写入照常。
* 换领:grace 中的旧锁号只能由原代理按原区间换领一次新锁号;
  逾期未换领,区间自动释放。
* 写入:提交时校验锁号仍有效(active)且其区间覆盖全部待写字节,
  否则拒绝并保留原内容。
"""
import os
import re
import sqlite3
import threading
import time

from flask import Flask, g, jsonify, request

FILE_SIZE = int(os.environ.get("FILE_SIZE", "256"))      # 新库初始化时的镜像大小
GRACE_SECONDS = float(os.environ.get("GRACE_SECONDS", "30"))
DB_PATH = os.environ.get(
    "DB_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "demo.db"),
)
PORT = int(os.environ.get("PORT", "8000"))
MAX_WRITE = 4096
HEX_RE = re.compile(r"^[0-9a-fA-F]*$")

app = Flask(__name__)
MUTEX = threading.RLock()  # 单进程演练:互斥锁保证"检查-写入"序列原子完成
SIZE = FILE_SIZE           # 实际生效的镜像大小(已有库以库内字节数为准),boot() 中确定

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS file_bytes (
  off INTEGER PRIMARY KEY CHECK (off >= 0),
  val INTEGER NOT NULL CHECK (val BETWEEN 0 AND 255)
);
CREATE TABLE IF NOT EXISTS locks (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  token         INTEGER NOT NULL UNIQUE,      -- 锁号(栅栏令牌),单调递增
  agent         TEXT NOT NULL,
  start_off     INTEGER NOT NULL,             -- 左闭
  end_off       INTEGER NOT NULL,             -- 右开
  state         TEXT NOT NULL
                CHECK (state IN ('active','grace','released','reclaimed')),
  acquired_at   REAL NOT NULL,
  grace_deadline REAL,
  closed_at     REAL,
  reclaim_of    INTEGER                       -- 由哪个旧锁号换领而来
);
CREATE TABLE IF NOT EXISTS events (
  id      INTEGER PRIMARY KEY AUTOINCREMENT,
  ts      REAL NOT NULL,
  agent   TEXT,
  action  TEXT NOT NULL,
  detail  TEXT
);
"""


# ---------------------------------------------------------------- 基础工具

def connect():
    db = sqlite3.connect(DB_PATH, timeout=10)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA busy_timeout=5000")
    return db


def get_db():
    """请求作用域连接。"""
    if "db" not in g:
        g.db = connect()
    return g.db


@app.teardown_appcontext
def close_db(_exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def log_event(db, agent, action, detail):
    db.execute(
        "INSERT INTO events(ts, agent, action, detail) VALUES (?,?,?,?)",
        (time.time(), agent, action, detail),
    )
    db.execute(
        "DELETE FROM events WHERE id NOT IN "
        "(SELECT id FROM events ORDER BY id DESC LIMIT 500)"
    )


def next_token(db):
    """分配单调递增锁号(栅栏令牌),重启不归零。"""
    tok = int(db.execute("SELECT value FROM meta WHERE key='next_token'").fetchone()[0])
    db.execute("UPDATE meta SET value=? WHERE key='next_token'", (str(tok + 1),))
    return tok


def expire_grace(db):
    """把已过暂留期的 grace 锁释放。每次决策前调用,保证判断基于最新状态。"""
    now_ts = time.time()
    cur = db.execute(
        "UPDATE locks SET state='released', closed_at=? "
        "WHERE state='grace' AND grace_deadline<=?",
        (now_ts, now_ts),
    )
    if cur.rowcount:
        log_event(db, None, "逾期释放", f"{cur.rowcount} 个暂留区间逾期未换领,已释放")


def recover_on_boot(db):
    """重启恢复:仍持有的锁转入 grace,暂留 GRACE_SECONDS 秒。"""
    now_ts = time.time()
    n = db.execute("SELECT COUNT(*) FROM locks WHERE state='active'").fetchone()[0]
    db.execute(
        "UPDATE locks SET state='grace', grace_deadline=? WHERE state='active'",
        (now_ts + GRACE_SECONDS,),
    )
    log_event(
        db, None, "服务重启",
        f"{n} 个持有中区间转入暂留,{GRACE_SECONDS:.0f}s 内仅原代理可凭旧锁号按原区间换领",
    )
    return n


def lock_dict(row, now_ts):
    d = {
        "token": row["token"],
        "agent": row["agent"],
        "start": row["start_off"],
        "end": row["end_off"],
        "state": row["state"],
        "acquired_at": row["acquired_at"],
        "reclaim_of": row["reclaim_of"],
    }
    if row["state"] == "grace" and row["grace_deadline"] is not None:
        d["grace_remaining"] = max(0.0, row["grace_deadline"] - now_ts)
    return d


def err(message, status=400, **extra):
    payload = {"ok": False, "error": message}
    payload.update(extra)
    return jsonify(payload), status


def body():
    return request.get_json(force=True, silent=True) or {}


def get_agent(d):
    return str(d.get("agent", "")).strip()[:32]


def get_int(d, key):
    try:
        return int(d.get(key))
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------- 启动恢复

def init_db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    db = connect()
    try:
        db.executescript(SCHEMA)
        if db.execute("SELECT COUNT(*) FROM file_bytes").fetchone()[0] == 0:
            db.executemany(
                "INSERT INTO file_bytes(off, val) VALUES (?, 0)",
                [(i,) for i in range(FILE_SIZE)],
            )
        db.execute("INSERT OR IGNORE INTO meta(key, value) VALUES ('next_token', '1')")
        db.commit()
        return db.execute("SELECT COUNT(*) FROM file_bytes").fetchone()[0]
    finally:
        db.close()


def boot():
    """进程启动入口:建库/播种,然后把重启前仍持有的锁转入暂留。"""
    global SIZE
    SIZE = init_db()
    db = connect()
    try:
        with db:
            recover_on_boot(db)
    finally:
        db.close()


boot()  # 模块加载即执行,保证任何请求到达前完成恢复


# ---------------------------------------------------------------- API

@app.post("/api/acquire")
def api_acquire():
    d = body()
    agent = get_agent(d)
    start, end = get_int(d, "start"), get_int(d, "end")
    if not agent:
        return err("缺少 agent")
    if start is None or end is None:
        return err("start/end 必须是整数")
    if not (0 <= start < end <= SIZE):
        return err(f"区间需满足 0 <= start < end <= {SIZE}(左闭右开)")
    with MUTEX:
        db = get_db()
        with db:
            expire_grace(db)
            conflict = db.execute(
                "SELECT * FROM locks WHERE state IN ('active','grace')"
                " AND start_off < ? AND ? < end_off ORDER BY token LIMIT 1",
                (end, start),
            ).fetchone()
            if conflict:
                log_event(
                    db, agent, "领锁被拒",
                    f"[{start},{end}) 与锁号 {conflict['token']}"
                    f"({conflict['agent']},{conflict['state']})"
                    f"[{conflict['start_off']},{conflict['end_off']}) 冲突",
                )
                hint = "区间在重启暂留中,请由原代理换领或等暂留期结束" \
                    if conflict["state"] == "grace" else "区间被占用"
                return err(f"领锁拒绝:{hint},与锁号 {conflict['token']} 冲突", 409,
                           conflict=lock_dict(conflict, time.time()))
            tok = next_token(db)
            db.execute(
                "INSERT INTO locks(token, agent, start_off, end_off, state, acquired_at)"
                " VALUES (?,?,?,?,'active',?)",
                (tok, agent, start, end, time.time()),
            )
            log_event(db, agent, "领锁", f"锁号 {tok} → [{start},{end})")
            return jsonify({"ok": True, "token": tok, "start": start, "end": end,
                            "message": f"锁号 {tok} 已授予 {agent}:[{start},{end})"})


@app.post("/api/release")
def api_release():
    d = body()
    agent, token = get_agent(d), get_int(d, "token")
    if not agent or token is None:
        return err("缺少 agent 或 token")
    with MUTEX:
        db = get_db()
        with db:
            expire_grace(db)
            lock = db.execute("SELECT * FROM locks WHERE token=?", (token,)).fetchone()
            if lock is None:
                return err("锁号不存在", 404)
            if lock["agent"] != agent:
                return err("锁号属于其他代理,不能释放", 403)
            if lock["state"] not in ("active", "grace"):
                return err(f"锁号已处于 {lock['state']} 状态", 409)
            db.execute("UPDATE locks SET state='released', closed_at=? WHERE id=?",
                       (time.time(), lock["id"]))
            log_event(db, agent, "释放",
                      f"锁号 {token} [{lock['start_off']},{lock['end_off']})")
            return jsonify({"ok": True, "message": f"锁号 {token} 已释放"})


@app.post("/api/reclaim")
def api_reclaim():
    """重启暂留期内,原代理凭旧锁号按原区间换领一次新锁号。"""
    d = body()
    agent, old_token = get_agent(d), get_int(d, "old_token")
    if not agent or old_token is None:
        return err("缺少 agent 或 old_token")
    with MUTEX:
        db = get_db()
        with db:
            expire_grace(db)
            old = db.execute("SELECT * FROM locks WHERE token=?", (old_token,)).fetchone()
            if old is None:
                return err("旧锁号不存在", 404)
            if old["agent"] != agent:
                return err("旧锁号属于其他代理,不能换领", 403)
            if old["state"] == "reclaimed":
                return err("旧锁号已换领过一次,不能重复使用", 409)
            if old["state"] == "released":
                return err("旧锁号已释放(逾期未换领或已主动释放),请重新领锁", 409)
            if old["state"] == "active":
                return err("锁号仍在有效期内,无需换领", 409)
            now_ts = time.time()
            new_tok = next_token(db)
            db.execute("UPDATE locks SET state='reclaimed', closed_at=? WHERE id=?",
                       (now_ts, old["id"]))
            db.execute(
                "INSERT INTO locks(token, agent, start_off, end_off, state,"
                " acquired_at, reclaim_of) VALUES (?,?,?,?,'active',?,?)",
                (new_tok, agent, old["start_off"], old["end_off"], now_ts, old["token"]),
            )
            log_event(db, agent, "换领",
                      f"旧锁号 {old['token']} → 新锁号 {new_tok},"
                      f"区间 [{old['start_off']},{old['end_off']})")
            return jsonify({"ok": True, "token": new_tok, "old_token": old["token"],
                            "start": old["start_off"], "end": old["end_off"],
                            "message": f"旧锁号 {old['token']} 已换领新锁号 {new_tok},"
                                       f"区间 [{old['start_off']},{old['end_off']})"})


@app.post("/api/write")
def api_write():
    d = body()
    agent, token, offset = get_agent(d), get_int(d, "token"), get_int(d, "offset")
    if not agent or token is None or offset is None:
        return err("缺少 agent / token / offset")
    raw = re.sub(r"\s+", "", str(d.get("data", "")))
    if not raw or not HEX_RE.match(raw) or len(raw) % 2:
        return err("data 需为非空偶数长度十六进制串(可含空格)")
    payload = bytes.fromhex(raw)
    if len(payload) > MAX_WRITE:
        return err(f"单次写入不能超过 {MAX_WRITE} 字节")
    if not (0 <= offset and offset + len(payload) <= SIZE):
        return err(f"写入越界:需 0 <= offset 且 offset+len <= {SIZE}")
    with MUTEX:
        db = get_db()
        with db:  # 校验与落库在同一事务,拒绝时不产生任何修改
            expire_grace(db)
            lock = db.execute("SELECT * FROM locks WHERE token=?", (token,)).fetchone()
            if lock is None or lock["agent"] != agent or lock["state"] != "active":
                if lock is None:
                    why = "锁号不存在"
                elif lock["agent"] != agent:
                    why = "锁号属于其他代理"
                else:
                    why = f"锁号状态为 {lock['state']},不是有效持有"
                log_event(db, agent, "写入被拒",
                          f"锁号 {token} @ {offset} +{len(payload)}B:{why};原内容保留")
                return err(f"写入拒绝:{why};原内容保留", 409)
            end = offset + len(payload)
            if not (lock["start_off"] <= offset and end <= lock["end_off"]):
                log_event(db, agent, "写入被拒",
                          f"锁号 {token} 区间 [{lock['start_off']},{lock['end_off']})"
                          f"不覆盖 [{offset},{end});原内容保留")
                return err(f"写入拒绝:锁号区间 [{lock['start_off']},{lock['end_off']})"
                           f"未覆盖全部待写字节 [{offset},{end});原内容保留", 409)
            db.executemany(
                "UPDATE file_bytes SET val=? WHERE off=?",
                [(b, offset + i) for i, b in enumerate(payload)],
            )
            log_event(db, agent, "写入", f"锁号 {token} @ {offset} +{len(payload)}B")
            return jsonify({"ok": True, "written": len(payload), "offset": offset,
                            "message": f"已写入 {len(payload)} 字节 @ {offset}"})


@app.post("/api/restart")
def api_restart():
    """模拟服务重启:与真实重启走同一条恢复路径(recover_on_boot)。"""
    with MUTEX:
        db = get_db()
        with db:
            n = recover_on_boot(db)
    return jsonify({"ok": True, "moved_to_grace": n,
                    "message": f"模拟重启完成:{n} 个持有中区间进入 "
                               f"{GRACE_SECONDS:.0f}s 暂留"})


@app.post("/api/reset")
def api_reset():
    """清空文件字节与锁表(锁号计数保持单调,便于演示)。"""
    with MUTEX:
        db = get_db()
        with db:
            db.execute("DELETE FROM locks")
            db.execute("UPDATE file_bytes SET val=0")
            log_event(db, None, "清空", "文件字节清零,锁表清空(锁号计数保持单调递增)")
    return jsonify({"ok": True, "message": "已清空文件与锁表"})


@app.get("/api/state")
def api_state():
    with MUTEX:
        db = get_db()
        with db:
            expire_grace(db)
        now_ts = time.time()
        locks = db.execute("SELECT * FROM locks ORDER BY token DESC LIMIT 50").fetchall()
        events = db.execute("SELECT * FROM events ORDER BY id DESC LIMIT 100").fetchall()
        data = db.execute("SELECT val FROM file_bytes ORDER BY off").fetchall()
        return jsonify({
            "ok": True,
            "now": now_ts,
            "file_size": SIZE,
            "grace_seconds": GRACE_SECONDS,
            "bytes": [r[0] for r in data],
            "locks": [lock_dict(r, now_ts) for r in locks],
            "events": [{"ts": e["ts"], "agent": e["agent"], "action": e["action"],
                        "detail": e["detail"]} for e in events],
        })


@app.get("/")
def index():
    return PAGE


# ---------------------------------------------------------------- 页面

PAGE = r"""<!doctype html>
<html lang="zh">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>备份镜像分段写锁演练</title>
<style>
 body{font-family:system-ui,-apple-system,sans-serif;margin:16px;background:#f6f7f9;color:#222}
 h1{font-size:19px;margin:0 0 4px}
 h2{font-size:15px;margin:0 0 8px}
 .sub{color:#666;font-size:12px;margin-bottom:12px}
 .bar{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:12px}
 button{padding:4px 10px;cursor:pointer;border:1px solid #bbb;border-radius:5px;background:#fff}
 button:hover{background:#eef}
 .panel{background:#fff;border:1px solid #ddd;border-radius:8px;padding:12px;margin-bottom:12px}
 .agents{display:flex;gap:12px;flex-wrap:wrap}
 .agent{flex:1;min-width:330px}
 .agentA{border-top:4px solid #4a7ddb}
 .agentB{border-top:4px solid #3da35d}
 .row{margin-top:8px;font-size:13px}
 input{padding:3px 6px;font-family:ui-monospace,monospace;border:1px solid #ccc;border-radius:4px}
 table.hex{font-family:ui-monospace,monospace;font-size:12px;border-collapse:collapse}
 table.hex td{padding:1px 4px;text-align:center;border:1px solid #eee;min-width:20px}
 td.off{color:#888;background:#fafafa}
 td.ascii{color:#555;border-left:2px solid #ccc;letter-spacing:1px}
 .bA{background:#cfe0ff} .bB{background:#c9efd6} .bX{background:#e2d9f3}
 .grace{background:#ffd9a0}
 table.locks{font-size:12px;border-collapse:collapse;width:100%}
 table.locks td,table.locks th{border:1px solid #ddd;padding:3px 7px;text-align:left}
 table.locks th{background:#f0f1f4}
 #log{font-size:12px;max-height:230px;overflow:auto;background:#14171c;color:#c8d6e5;
      padding:8px;border-radius:6px;white-space:pre-wrap;font-family:ui-monospace,monospace}
 #msg{font-weight:600;font-size:13px}
 .ok{color:#0a7a2f} .bad{color:#c02020}
 .legend{font-size:12px;color:#555;display:flex;gap:14px;flex-wrap:wrap;margin-top:6px}
 .chip{display:inline-block;width:11px;height:11px;border:1px solid #999;vertical-align:-1px;margin-right:4px}
</style>
</head>
<body>
<h1>备份镜像分段写锁演练</h1>
<div class="sub" id="meta"></div>
<div class="bar">
  <span style="font-size:13px">服务器时间 <b id="clock">-</b></span>
  <button onclick="doRestart()">模拟服务重启</button>
  <button onclick="doReset()">清空重来</button>
  <span id="msg"></span>
</div>

<div class="panel">
  <h2>文件字节(SQLite 中的实际内容)</h2>
  <div id="hex" style="overflow:auto"></div>
  <div class="legend">
    <span><span class="chip" style="background:#cfe0ff"></span>代理 A 持有</span>
    <span><span class="chip" style="background:#c9efd6"></span>代理 B 持有</span>
    <span><span class="chip" style="background:#ffd9a0"></span>重启暂留(grace)</span>
  </div>
</div>

<div class="agents" id="agents"></div>

<div class="panel">
  <h2>锁表</h2>
  <div id="locks"></div>
</div>

<div class="panel">
  <h2>事件日志</h2>
  <div id="log"></div>
</div>

<script>
const AGENTS = ["A", "B"];

function gv(id){ return document.getElementById(id).value; }
function sv(id, v){ document.getElementById(id).value = v; }

function showMsg(j){
  const el = document.getElementById("msg");
  if (j.ok){ el.className = "ok"; el.textContent = "✔ " + (j.message || "成功"); }
  else { el.className = "bad"; el.textContent = "✘ " + (j.error || "失败"); }
}

async function post(path, payload){
  const r = await fetch(path, {method:"POST", headers:{"Content-Type":"application/json"},
                               body: JSON.stringify(payload || {})});
  const j = await r.json();
  showMsg(j);
  refresh();
  return j;
}

function acquire(a){
  post("/api/acquire", {agent:a, start:Number(gv(a+"-s")), end:Number(gv(a+"-e"))})
    .then(j => { if (j.ok) { sv(a+"-wt", j.token); sv(a+"-rt", j.token); } });
}
function releaseToken(a){ post("/api/release", {agent:a, token:Number(gv(a+"-rt"))}); }
function releaseRow(agent, token){ post("/api/release", {agent, token}); }
function reclaim(a){
  post("/api/reclaim", {agent:a, old_token:Number(gv(a+"-old"))})
    .then(j => { if (j.ok) { sv(a+"-wt", j.token); sv(a+"-rt", j.token); } });
}
function reclaimRow(agent, token){
  post("/api/reclaim", {agent, old_token:token});
}
function writeBytes(a){
  post("/api/write", {agent:a, token:Number(gv(a+"-wt")),
                      offset:Number(gv(a+"-wo")), data:gv(a+"-wd")});
}
function fill(a){
  const off = Number(gv(a+"-wo")) || 0;
  const text = a + " was here @" + off + " ";
  sv(a+"-wd", Array.from(text).map(c => c.charCodeAt(0).toString(16).padStart(2,"0")).join(" "));
}
function doRestart(){ post("/api/restart", {}); }
function doReset(){ if (confirm("清空文件字节与锁表?")) post("/api/reset", {}); }

function agentPanel(a){
  const dfltS = a === "A" ? 0 : 64, dfltE = a === "A" ? 64 : 128;
  return `<div class="panel agent agent${a}">
    <h2>代理 ${a}</h2>
    <div class="row">领锁 [start, end):
      <input id="${a}-s" size="4" value="${dfltS}"> –
      <input id="${a}-e" size="4" value="${dfltE}">
      <button onclick="acquire('${a}')">领锁</button></div>
    <div class="row">换领(重启暂留期内): 旧锁号
      <input id="${a}-old" size="6">
      <button onclick="reclaim('${a}')">换领</button></div>
    <div class="row">写入: 锁号 <input id="${a}-wt" size="6">
      偏移 <input id="${a}-wo" size="4" value="${dfltS}">
      数据(hex) <input id="${a}-wd" size="26" placeholder="如 48 65 6c 6c 6f">
      <button onclick="writeBytes('${a}')">提交写入</button>
      <button onclick="fill('${a}')">填入示例</button></div>
    <div class="row">释放: 锁号 <input id="${a}-rt" size="6">
      <button onclick="releaseToken('${a}')">释放</button></div>
  </div>`;
}

function renderHex(st){
  const size = st.file_size, cov = new Array(size).fill("");
  for (const l of st.locks){
    if (l.state !== "active" && l.state !== "grace") continue;
    const cls = l.state === "grace" ? "grace"
              : (l.agent === "A" ? "bA" : l.agent === "B" ? "bB" : "bX");
    for (let i = l.start; i < l.end && i < size; i++) cov[i] = cls;
  }
  let html = '<table class="hex">';
  for (let row = 0; row < size; row += 16){
    html += `<tr><td class="off">${row.toString(16).padStart(4,"0")}</td>`;
    let ascii = "";
    for (let i = row; i < row + 16 && i < size; i++){
      const v = st.bytes[i];
      html += `<td class="${cov[i]}" title="偏移 ${i} (0x${i.toString(16)})">${v.toString(16).padStart(2,"0")}</td>`;
      ascii += (v >= 32 && v < 127) ? String.fromCharCode(v) : "·";
    }
    html += `<td class="ascii">${ascii}</td></tr>`;
  }
  document.getElementById("hex").innerHTML = html + "</table>";
}

function renderLocks(st){
  if (!st.locks.length){
    document.getElementById("locks").innerHTML = "<i style='color:#888'>暂无锁记录</i>";
    return;
  }
  let html = `<table class="locks"><tr>
    <th>锁号</th><th>代理</th><th>区间 [start, end)</th><th>状态</th>
    <th>暂留剩余</th><th>换领自</th><th>操作</th></tr>`;
  for (const l of st.locks){
    const remain = l.state === "grace" ? (l.grace_remaining ?? 0).toFixed(0) + " s" : "";
    let ops = "";
    if (l.state === "active" || l.state === "grace")
      ops += `<button onclick="releaseRow('${l.agent}', ${l.token})">释放</button> `;
    if (l.state === "grace")
      ops += `<button onclick="reclaimRow('${l.agent}', ${l.token})">换领</button>`;
    html += `<tr><td>${l.token}</td><td>${l.agent}</td>
      <td>[${l.start}, ${l.end})</td><td>${l.state}</td><td>${remain}</td>
      <td>${l.reclaim_of ?? ""}</td><td>${ops}</td></tr>`;
  }
  document.getElementById("locks").innerHTML = html + "</table>";
}

function renderLog(st){
  const lines = st.events.map(e => {
    const t = new Date(e.ts * 1000).toLocaleTimeString("zh-CN", {hour12:false});
    return `${t} [${e.agent ?? "系统"}] ${e.action} — ${e.detail}`;
  });
  document.getElementById("log").textContent = lines.join("\n") || "(空)";
}

async function refresh(){
  try{
    const r = await fetch("/api/state");
    const st = await r.json();
    document.getElementById("meta").textContent =
      `镜像 ${st.file_size} 字节 · 重启暂留 ${st.grace_seconds}s · 区间左闭右开 [start, end)`;
    document.getElementById("clock").textContent =
      new Date(st.now * 1000).toLocaleTimeString("zh-CN", {hour12:false});
    renderHex(st); renderLocks(st); renderLog(st);
  }catch(e){ /* 服务重启中,下一轮再试 */ }
}

document.getElementById("agents").innerHTML = AGENTS.map(agentPanel).join("");
refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>
"""

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
