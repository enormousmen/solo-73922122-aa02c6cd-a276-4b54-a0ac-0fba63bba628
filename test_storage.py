#!/usr/bin/env python3
"""存储层优化专项测试:定长块镜像存储。

在本进程内加载 app 模块,用 Flask test_client 走完整 HTTP 路径,
另用 sqlite3 直查库文件核对行数。importlib.reload 相当于一次真实
进程重启(模块加载即执行 boot 恢复)。

覆盖断言:
  1. 新卷:单块写改动 1 行、跨块写改动 2 行,行数 ≤ ceil(大小/4096)
  2. 反复覆盖同一区间,数据行数不随写入次数增长
  3. 进程重启后已确认写入仍可读
  4. 写事务中途故障 → 整笔回滚:镜像、锁、事件均无残留
  5. 旧版逐字节卷:无需整盘转换即可接着读写,范围外字节保留原值,
     旧表行数不变,旧锁按原规则转入暂留并可换领
  6. 清空后全盘读零,两表行数归零

用法: python3 test_storage.py
"""
import importlib
import os
import sqlite3
import sys
import tempfile

FAILURES = []
CHECKS = [0]

TMP = tempfile.mkdtemp(prefix="storage-test-")
FRESH_DB = os.path.join(TMP, "fresh.db")
LEGACY_DB = os.path.join(TMP, "legacy.db")
SIZE = 8192          # 2 个 4096B 块
BLOCK = 4096

os.environ["DB_PATH"] = FRESH_DB   # 首次 import 即执行 boot(),先指好库
os.environ["FILE_SIZE"] = str(SIZE)
os.environ["GRACE_SECONDS"] = "30"
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import app as appmod               # noqa: E402


def check(name, cond, detail=""):
    CHECKS[0] += 1
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        FAILURES.append(name)


def boot_app(db_path, size=SIZE, grace="30"):
    """把应用"重启"到指定数据库上,返回 (模块, test_client)。"""
    os.environ["DB_PATH"] = db_path
    os.environ["FILE_SIZE"] = str(size)
    os.environ["GRACE_SECONDS"] = grace
    importlib.reload(appmod)       # 模块级 boot():建库/识别旧卷 + 锁恢复
    return appmod, appmod.app.test_client()


def rows(db_path, table):
    db = sqlite3.connect(db_path)
    try:
        return db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    finally:
        db.close()


def state(client):
    r = client.get("/api/state")
    assert r.status_code == 200, f"state 接口异常: {r.status_code}"
    return r.get_json()


def acquire(client, agent, start, end):
    r = client.post("/api/acquire", json={"agent": agent, "start": start, "end": end})
    j = r.get_json()
    assert r.status_code == 200 and j["ok"], f"领锁失败: {j}"
    return j["token"]


def write(client, agent, token, offset, payload):
    return client.post("/api/write", json={
        "agent": agent, "token": token, "offset": offset, "data": payload.hex()})


def hx(b):
    return bytes(b).hex()


# ---------------------------------------------------------------- 1. 新卷块存储

def test_fresh_volume():
    print("\n== 新卷:块式存储与每笔 ≤2 行 ==")
    mod, client = boot_app(FRESH_DB)
    st = state(client)
    check("新卷镜像大小 8192", st["file_size"] == SIZE, str(st["file_size"]))
    check("新卷初始数据行数 0(不再逐字节播种)",
          st["storage_rows"] == 0 and st["legacy_rows"] == 0,
          f"blocks={st['storage_rows']} legacy={st['legacy_rows']}")
    check("新卷初始全盘读零", st["bytes"] == [0] * SIZE)

    tok = acquire(client, "A", 0, SIZE)

    p1 = bytes((i * 13 + 1) % 256 for i in range(BLOCK))
    r = write(client, "A", tok, 0, p1).get_json()
    check("单块写 @0 +4096B 改动 1 行", r["ok"] and r["rows_changed"] == 1, str(r))
    check("单块写后数据行数 1", rows(FRESH_DB, "file_blocks") == 1)

    p2 = bytes((i * 29 + 7) % 256 for i in range(BLOCK))
    r = write(client, "A", tok, 4000, p2).get_json()   # 跨块:4000..8095
    check("跨块写 @4000 +4096B 改动 2 行", r["ok"] and r["rows_changed"] == 2, str(r))
    check("跨块写后数据行数 2(1 更新 + 1 插入)",
          rows(FRESH_DB, "file_blocks") == 2)

    st = state(client)
    expect = bytearray(SIZE)
    expect[0:BLOCK] = p1
    expect[4000:8096] = p2
    check("两次写入后镜像内容正确(接缝处无串字节)",
          bytes(st["bytes"]) == bytes(expect))

    p3 = bytes(range(16))
    r = write(client, "A", tok, 4090, p3).get_json()   # 跨块小写:4090..4105
    check("跨块小写 @4090 +16B 同样只改动 2 行", r["ok"] and r["rows_changed"] == 2)
    st = state(client)
    expect[4090:4106] = p3
    check("跨块小写内容正确", bytes(st["bytes"]) == bytes(expect))

    # 反复覆盖同一区间:行数不得随写入次数增长
    for i in range(20):
        r = write(client, "A", tok, 4000, p2).get_json()
        assert r["ok"], r
    check("同一区间反复覆盖 20 次后数据行数仍为 2",
          rows(FRESH_DB, "file_blocks") == 2)
    st = state(client)
    expect[4000:8096] = p2
    check("反复覆盖后内容仍正确", bytes(st["bytes"]) == bytes(expect))
    return tok


# ---------------------------------------------------------------- 2. 重启持久化

def test_restart_persistence(before_bytes):
    print("\n== 进程重启:已确认写入仍可读 ==")
    mod, client = boot_app(FRESH_DB)   # reload = 真实进程重启走同一恢复路径
    st = state(client)
    check("重启后镜像字节与重启前一致", bytes(st["bytes"]) == before_bytes)
    check("重启后数据行数不变", st["storage_rows"] == 2, str(st["storage_rows"]))
    check("重启后旧锁转入暂留",
          any(l["state"] == "grace" for l in st["locks"]),
          str([(l["token"], l["state"]) for l in st["locks"]]))


# ---------------------------------------------------------------- 3. 失败回滚

class Saboteur:
    """包装真实连接:第 2 次写 file_blocks 时抛错,模拟落盘中途故障。"""

    def __init__(self, real):
        object.__setattr__(self, "_real", real)
        object.__setattr__(self, "block_writes", 0)

    def execute(self, sql, params=()):
        if sql.lstrip().upper().startswith("INSERT INTO FILE_BLOCKS"):
            object.__setattr__(self, "block_writes", self.block_writes + 1)
            if self.block_writes == 2:
                raise sqlite3.OperationalError("模拟落盘故障:第 2 块写失败")
        return self._real.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._real, name)

    def __setattr__(self, name, value):
        setattr(self._real, name, value)

    def __enter__(self):
        return self._real.__enter__()

    def __exit__(self, *exc):
        return self._real.__exit__(*exc)


def test_rollback():
    print("\n== 写事务中途故障:整笔回滚 ==")
    mod, client = boot_app(FRESH_DB)
    client.post("/api/reset")
    tok = acquire(client, "A", 0, SIZE)
    good = bytes((i * 3 + 5) % 256 for i in range(BLOCK))
    r = write(client, "A", tok, 4000, good).get_json()
    assert r["ok"], r
    snap = bytes(state(client)["bytes"])
    snap_rows = rows(FRESH_DB, "file_blocks")
    snap_events = len(state(client)["events"])

    real_connect = mod.connect
    mod.connect = lambda: Saboteur(real_connect())
    try:
        evil = bytes((i * 7 + 11) % 256 for i in range(BLOCK))
        resp = write(client, "A", tok, 4000, evil)     # 跨块,第 2 块必炸
    finally:
        mod.connect = real_connect
    check("中途故障的写入返回 500", resp.status_code == 500, str(resp.status_code))

    st = state(client)
    check("故障后镜像字节与故障前一致(第 1 块未残留)",
          bytes(st["bytes"]) == snap)
    check("故障后数据行数不变", rows(FRESH_DB, "file_blocks") == snap_rows,
          f"{snap_rows} -> {rows(FRESH_DB, 'file_blocks')}")
    check("故障笔未留下事件记录(同事务回滚)",
          len(st["events"]) == snap_events,
          f"{snap_events} -> {len(st['events'])}")

    r = write(client, "A", tok, 4096, good).get_json()  # 锁未被故障殃及
    check("故障后原锁号仍可有效写入", r["ok"] and r["rows_changed"] == 1, str(r))
    st = state(client)
    check("恢复后写入内容正确", bytes(st["bytes"][4096:8192]) == good)


# ---------------------------------------------------------------- 4. 旧卷兼容

OLD_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE file_bytes (
  off INTEGER PRIMARY KEY CHECK (off >= 0),
  val INTEGER NOT NULL CHECK (val BETWEEN 0 AND 255));
CREATE TABLE locks (
  id INTEGER PRIMARY KEY AUTOINCREMENT, token INTEGER NOT NULL UNIQUE,
  agent TEXT NOT NULL, start_off INTEGER NOT NULL, end_off INTEGER NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('active','grace','released','reclaimed')),
  acquired_at REAL NOT NULL, grace_deadline REAL, closed_at REAL,
  reclaim_of INTEGER);
CREATE TABLE events (
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL,
  agent TEXT, action TEXT NOT NULL, detail TEXT);
"""

PATTERN = bytes((i * 31 + 17) % 256 for i in range(SIZE))   # 旧卷原始字节


def make_legacy_db():
    """按旧版 schema 手工造一个数据卷:逐字节 8192 行 + 一个持有中的锁。"""
    if os.path.exists(LEGACY_DB):
        os.remove(LEGACY_DB)
    db = sqlite3.connect(LEGACY_DB)
    try:
        db.executescript(OLD_SCHEMA)
        db.executemany("INSERT INTO file_bytes(off, val) VALUES (?,?)",
                       [(i, PATTERN[i]) for i in range(SIZE)])
        db.execute("INSERT INTO meta(key, value) VALUES ('next_token', '100')")
        db.execute(
            "INSERT INTO locks(token, agent, start_off, end_off, state, acquired_at)"
            " VALUES (99, 'OLD', 0, 8192, 'active', 1.0)")
        db.commit()
    finally:
        db.close()


def test_legacy_volume():
    print("\n== 旧数据卷:免整盘转换,接着读写 ==")
    make_legacy_db()
    mod, client = boot_app(LEGACY_DB)
    st = state(client)
    check("旧卷镜像大小按逐字节行数识别为 8192", st["file_size"] == SIZE)
    check("旧卷字节原样可读(未转换)", bytes(st["bytes"]) == PATTERN)
    check("旧卷启动后块表 0 行、旧表 8192 行(未搬动数据)",
          st["storage_rows"] == 0 and st["legacy_rows"] == SIZE,
          f"blocks={st['storage_rows']} legacy={st['legacy_rows']}")
    check("旧卷上持有中的锁按原规则转入暂留",
          any(l["state"] == "grace" and l["agent"] == "OLD" for l in st["locks"]),
          str([(l["agent"], l["state"]) for l in st["locks"]]))

    r = client.post("/api/acquire", json={"agent": "A", "start": 0, "end": 4096})
    check("暂留期内他台代理领锁被拒(旧卷恢复规则不变)", r.status_code == 409)

    r = client.post("/api/reclaim", json={"agent": "OLD", "old_token": 99})
    j = r.get_json()
    check("旧卷遗留锁可由原代理换领", r.status_code == 200 and j["ok"], str(j))
    tok = j.get("token", 0)
    check("换领新锁号接续旧计数(>99)", tok >= 100, str(tok))

    p1 = bytes((i * 5 + 2) % 256 for i in range(BLOCK))
    r = write(client, "OLD", tok, 0, p1).get_json()
    check("旧卷单块写 @0 改动 1 行", r["ok"] and r["rows_changed"] == 1, str(r))

    p2 = bytes((i * 11 + 3) % 256 for i in range(BLOCK))
    r = write(client, "OLD", tok, 2048, p2).get_json()   # 跨块 2048..6143
    check("旧卷跨块写 @2048 改动 2 行", r["ok"] and r["rows_changed"] == 2, str(r))
    check("写入后旧表行数不变(未转换、未清理)",
          rows(LEGACY_DB, "file_bytes") == SIZE)
    check("写入后块表 2 行", rows(LEGACY_DB, "file_blocks") == 2)

    expect = bytearray(PATTERN)
    expect[0:BLOCK] = p1
    expect[2048:6144] = p2
    st = state(client)
    check("旧卷范围外字节保留原值、范围内为新值",
          bytes(st["bytes"]) == bytes(expect))

    mod, client = boot_app(LEGACY_DB)   # 重启后再读:块表与旧表叠加仍正确
    st = state(client)
    check("重启后旧卷内容仍正确", bytes(st["bytes"]) == bytes(expect))
    check("重启后旧表仍未被搬动", st["legacy_rows"] == SIZE)

    client.post("/api/reset")
    st = state(client)
    check("清空后全盘读零", st["bytes"] == [0] * SIZE)
    check("清空后两表行数归零",
          st["storage_rows"] == 0 and st["legacy_rows"] == 0)


# ---------------------------------------------------------------- main

def main():
    print(f"== 存储层专项测试(临时目录 {TMP}) ==")
    tok = test_fresh_volume()
    test_restart_persistence(bytes(state(appmod.app.test_client())["bytes"]))
    test_rollback()
    test_legacy_volume()
    print(f"\n== {CHECKS[0] - len(FAILURES)}/{CHECKS[0]} 项通过 ==")
    if FAILURES:
        print("失败项:", ", ".join(FAILURES))
        return 1
    print("全部通过 ✔")
    return 0


if __name__ == "__main__":
    sys.exit(main())
