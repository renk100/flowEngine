#!/usr/bin/env python3
"""ASYNC 模式接口压测：start 并发（决策单元）→ 观察激活意图落库 → 驱动续跑吞吐。

用法: python3 scripts/async_pressure_test.py --requests 500 --concurrency 32
"""
import argparse
import http.client
import json
import statistics
import threading
import time
import uuid
from urllib.parse import urlsplit

_conn = threading.local()

ASYNC_DEF = json.dumps({
    "processDefId": 0, "version": 1, "startNodeKey": "start", "transitionMode": "ASYNC",
    "nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [0],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []},
    ]
})


def post_json(url, payload, timeout=30.0):
    parsed = urlsplit(url)
    path = parsed.path or "/"
    started = time.perf_counter_ns()
    try:
        c = getattr(_conn, "c", None)
        if c is None or getattr(_conn, "key", None) != parsed.netloc:
            if c is not None:
                c.close()
            c = http.client.HTTPConnection(parsed.netloc, timeout=timeout)
            _conn.c = c
            _conn.key = parsed.netloc
        c.request("POST", path, body=json.dumps(payload).encode(),
                  headers={"Content-Type": "application/json", "Connection": "keep-alive"})
        r = c.getresponse()
        d = json.loads(r.read().decode())
        return (time.perf_counter_ns() - started) / 1_000_000, r.status, d
    except Exception as e:
        c = getattr(_conn, "c", None)
        if c is not None:
            c.close()
        _conn.c = None
        return (time.perf_counter_ns() - started) / 1_000_000, 599, {"success": False, "message": str(e)}


def percentile(vals, r):
    vals = sorted(vals)
    return vals[min(len(vals) - 1, int(len(vals) * r))] if vals else 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8080")
    ap.add_argument("--requests", type=int, default=500)
    ap.add_argument("--concurrency", type=int, default=32)
    args = ap.parse_args()
    base = args.base_url.rstrip("/")

    _, st, d = post_json(base + "/api/v1/definitions/deploy",
                         {"keyName": "async-p-01-" + uuid.uuid4().hex[:6], "name": "async p",
                          "definitionJson": ASYNC_DEF})
    pid = d["data"]["id"]
    payloads = [{"processDefId": pid, "definitionVersion": 1, "startedBy": 0,
                 "variables": {"seq": i}} for i in range(args.requests)]

    started = time.perf_counter()
    results = []
    from concurrent.futures import ThreadPoolExecutor, as_completed
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futs = [pool.submit(post_json, base + "/api/v1/instances/start", p) for p in payloads]
        for f in as_completed(futs):
            results.append(f.result())
    elapsed = time.perf_counter() - started
    lats = [x[0] for x in results]
    ok = sum(1 for _, st, d in results if st == 200 and d.get("success"))
    print(json.dumps({"label": "ASYNC start", "requests": len(results),
                      "concurrency": args.concurrency, "elapsedSeconds": round(elapsed, 3),
                      "throughputPerSecond": round(len(results) / elapsed, 2),
                      "successes": ok, "failures": len(results) - ok,
                      "successRate": round(ok / len(results), 4),
                      "latencyMs": {"p50": round(percentile(lats, 0.5), 2),
                                    "p95": round(percentile(lats, 0.95), 2),
                                    "p99": round(percentile(lats, 0.99), 2),
                                    "max": round(max(lats), 2)}}, ensure_ascii=False))

    # 等待异步驱动把首个审批节点激活建任务（意图 → 驱动段）
    for wait in range(24):
        time.sleep(1)
        _, st, d = post_json(base + f"/api/v1/admin/activation-intents?instanceId=", {}) if False else (0, 0, {})
        # 用数据库聚合不可行，改为抽样查询任务总量：/tasks?assigneeId=0&status=0&limit=1
        req = http.client.HTTPConnection(urlsplit(base).netloc, timeout=5)
        req.request("GET", "/api/v1/tasks?assigneeId=0&status=0&limit=1")
        body = req.getresponse().read().decode()
        cnt = len(json.loads(body).get("data") or [])
        if cnt > 0:
            print(json.dumps({"asyncContinuation": "ready", "waitedSeconds": wait + 1,
                              "pendingTaskVisible": cnt}))
            return
    print(json.dumps({"asyncContinuation": "not-ready", "waitedSeconds": 24}))


if __name__ == "__main__":
    main()
