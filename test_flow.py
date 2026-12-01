#!/usr/bin/env python3
"""端到端演练脚本:对运行中的服务验证重启 / 暂留 / 换领 / 写入语义。

用法:
    python3 test_flow.py            # 默认打 http://127.0.0.1:8000
    BASE_URL=http://host:port python3 test_flow.py

覆盖断言:
  1. 领锁 / 释放 / 冲突拒绝(左闭右开区间)
  2. 写入校验:锁号无效、越界、区间未覆盖全部待写字节 → 拒绝且原内容保留
  3. 重启后:已确认写入仍可读;原持有区间暂留,他台代理领不走
  4. 暂留期内:无冲突的领锁与写入照常
  5. 旧锁号仅原代理可按原区间换领一次;旧锁号不能直接写
  6. 逾期未换领 → 区间释放,他人可领
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")
FAILURES = []
CHECKS = [0]


def call(method, path, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def check(name, cond, detail=""):
    CHECKS[0] += 1
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        FAILURES.append(name)


def hx(text):
    return text.encode().hex()


def file_bytes():
    code, j = call("GET", "/api/state")
    assert code == 200, f"state 接口异常: {code}"
    return j


def region(bs, off, n):
    return bytes(bs[off:off + n]).decode("utf-8", "replace")


def main():
    print(f"== 目标服务 {BASE} ==")
    st = file_bytes()
    size, grace = st["file_size"], st["grace_seconds"]
    print(f"镜像 {size} 字节,暂留 {grace:.0f}s\n")

    # ---- 0. 归零 ----------------------------------------------------------
    code, j = call("POST", "/api/reset")
    check("清空环境", code == 200 and j["ok"])

    # ---- 1. 基本领锁与写入 -------------------------------------------------
    code, j = call("POST", "/api/acquire", {"agent": "A", "start": 0, "end": 64})
    check("A 领 [0,64)", code == 200 and j["ok"])
    t1 = j.get("token")

    code, j = call("POST", "/api/acquire", {"agent": "B", "start": 32, "end": 96})
    check("B 领 [32,96) 与 A 冲突被拒", code == 409 and not j["ok"])

    code, j = call("POST", "/api/acquire", {"agent": "A", "start": 0, "end": 99999})
    check("越界领锁被拒", code == 400 and not j["ok"])

    code, j = call("POST", "/api/write", {"agent": "A", "token": t1,
                                          "offset": 0, "data": hx("HELLO-A")})
    check("A 用有效锁号写入 @0", code == 200 and j["ok"])

    before = file_bytes()["bytes"]
    code, j = call("POST", "/api/write", {"agent": "A", "token": t1,
                                          "offset": 60, "data": hx("12345678")})
    check("跨出锁区间的写入被拒(60+8 超出 [0,64))", code == 409 and not j["ok"])
    code, j = call("POST", "/api/write", {"agent": "A", "token": 999999,
                                          "offset": 0, "data": hx("XX")})
    check("不存在的锁号写入被拒", code == 409 and not j["ok"])
    after = file_bytes()["bytes"]
    check("被拒写入未改动原内容", before == after)

    # ---- 2. 重启:暂留语义 --------------------------------------------------
    code, j = call("POST", "/api/restart")
    check("模拟重启", code == 200 and j.get("moved_to_grace") == 1, str(j))

    bs = file_bytes()["bytes"]
    check("重启后已确认写入仍可读", region(bs, 0, 7) == "HELLO-A",
          repr(region(bs, 0, 7)))

    code, j = call("POST", "/api/acquire", {"agent": "B", "start": 0, "end": 64})
    check("暂留期内 B 领 [0,64) 被拒", code == 409 and not j["ok"])

    code, j = call("POST", "/api/acquire", {"agent": "B", "start": 64, "end": 128})
    check("暂留期内 B 领无冲突区间 [64,128) 照常", code == 200 and j["ok"])
    t2 = j.get("token")
    code, j = call("POST", "/api/write", {"agent": "B", "token": t2,
                                          "offset": 64, "data": hx("HELLO-B")})
    check("暂留期内无冲突写入照常", code == 200 and j["ok"])

    code, j = call("POST", "/api/write", {"agent": "A", "token": t1,
                                          "offset": 8, "data": hx("STILL-A")})
    check("暂留期内旧锁号不能直接写", code == 409 and not j["ok"])

    # ---- 3. 换领语义 -------------------------------------------------------
    code, j = call("POST", "/api/reclaim", {"agent": "B", "old_token": t1})
    check("非原代理换领被拒", code == 403 and not j["ok"])

    code, j = call("POST", "/api/reclaim", {"agent": "A", "old_token": t1})
    check("A 凭旧锁号换领成功", code == 200 and j["ok"], str(j.get("message", "")))
    t3 = j.get("token")
    check("换领区间保持原区间 [0,64)", j.get("start") == 0 and j.get("end") == 64)

    code, j = call("POST", "/api/reclaim", {"agent": "A", "old_token": t1})
    check("同一旧锁号不能换领第二次", code == 409 and not j["ok"])

    code, j = call("POST", "/api/write", {"agent": "A", "token": t1,
                                          "offset": 8, "data": hx("STILL-A")})
    check("换领后旧锁号失效,写入被拒", code == 409 and not j["ok"])

    code, j = call("POST", "/api/write", {"agent": "A", "token": t3,
                                          "offset": 8, "data": hx("STILL-A")})
    check("新锁号写入成功", code == 200 and j["ok"])

    bs = file_bytes()["bytes"]
    check("文件内容符合全部已确认写入",
          region(bs, 0, 7) == "HELLO-A" and region(bs, 8, 7) == "STILL-A"
          and region(bs, 64, 7) == "HELLO-B",
          f"[0]={region(bs,0,7)!r} [8]={region(bs,8,7)!r} [64]={region(bs,64,7)!r}")

    # ---- 4. 逾期未换领 → 释放 ---------------------------------------------
    code, j = call("POST", "/api/acquire", {"agent": "B", "start": 128, "end": 192})
    check("B 领 [128,192)", code == 200 and j["ok"])
    t4 = j.get("token")
    call("POST", "/api/restart")

    code, j = call("POST", "/api/acquire", {"agent": "A", "start": 128, "end": 192})
    check("暂留期内 A 领 [128,192) 被拒", code == 409 and not j["ok"])

    print(f"等待暂留期 {grace:.0f}s 结束(B 不换领 t4)...")
    time.sleep(grace + 1.5)

    code, j = call("POST", "/api/acquire", {"agent": "A", "start": 128, "end": 192})
    check("逾期后 A 领到 [128,192)", code == 200 and j["ok"])

    code, j = call("POST", "/api/reclaim", {"agent": "B", "old_token": t4})
    check("逾期后旧锁号换领被拒", code == 409 and not j["ok"])

    # ---- 汇总 ---------------------------------------------------------------
    print(f"\n== {CHECKS[0] - len(FAILURES)}/{CHECKS[0]} 项通过 ==")
    if FAILURES:
        print("失败项:", ", ".join(FAILURES))
        return 1
    print("全部通过 ✔")
    return 0


if __name__ == "__main__":
    sys.exit(main())
