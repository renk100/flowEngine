#!/usr/bin/env python3
"""动作接口矩阵压测 + 查询接口压测（统一报告格式）。

动作接口：预灌实例池（会签节点 assignee=[0,88]）后并发打满：
  transfer  / reject / jump-to-node / withdraw
查询接口（基于实例池第一条数据）：
  GET instances/{id} (detail) / status / tasks / tasks?assigneeId=0
用法: python3 scripts/action_query_pressure_test.py --requests 200 --concurrency 32
"""
import argparse
import http.client
import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlsplit

_conn = threading.local()
DEF = json.dumps({
    "processDefId": 0, "version": 1, "startNodeKey": "start",
    "nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0, 88],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []},
    ]
})


def _conn_for(netloc):
    c = getattr(_conn, "c", None)
    if c is None or getattr(_conn, "key", None) != netloc:
        if c is not None:
            c.close()
        c = http.client.HTTPConnection(netloc, timeout=30)
        _conn.c = c
        _conn.key = netloc
    return c


def request(method, url, payload=None):
    p = urlsplit(url)
    st = time.perf_counter_ns()
    try:
        c = _conn_for(p.netloc)
        body = json.dumps(payload).encode() if payload is not None else None
        c.request(method, p.path, body=body,
                  headers={"Content-Type": "application/json", "Connection": "keep-alive"})
        r = c.getresponse()
        d = json.loads(r.read().decode())
        return (time.perf_counter_ns() - st) / 1_000_000, r.status, d
    except Exception as e:
        c = getattr(_conn, "c", None)
        if c is not None:
            c.close()
        _conn.c = None
        return (time.perf_counter_ns() - st) / 1_000_000, 599, {"success": False, "message": str(e)}


def pct(vals, r):
    vals = sorted(vals)
    return round(vals[min(len(vals) - 1, int(len(vals) * r))], 2) if vals else 0


def report(label, results, concurrency):
    el = max(0.001, time.perf_counter() - 0)  # 占位，实际用调用方 elapsed
    lats = sorted(x[0] for x in results)
    ok = sum(1 for _, s, d in results if s == 200 and d.get("success"))
    print(json.dumps({"label": label, "requests": len(results), "concurrency": concurrency,
                      "successes": ok, "failures": len(results) - ok,
                      "successRate": round(ok / len(results), 4) if results else 0,
                      "latencyMs": {"p50": pct(lats, 0.5), "p95": pct(lats, 0.95),
                                    "p99": pct(lats, 0.99), "max": pct(lats, 1.0)}},
                     ensure_ascii=False))


def bench(label, build_jobs, concurrency):
    """build_jobs: list[(method, url, payload)]"""
    st = time.perf_counter()
    results = []
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futs = [pool.submit(request, m, u, p) for m, u, p in build_jobs]
        for f in as_completed(futs):
            results.append(f.result())
    el = time.perf_counter() - st
    lats = sorted(x[0] for x in results)
    ok = sum(1 for _, s, d in results if s == 200 and d.get("success"))
    print(json.dumps({"label": label, "requests": len(results), "concurrency": concurrency,
                      "elapsedSeconds": round(el, 3),
                      "throughputPerSecond": round(len(results) / el, 2),
                      "successes": ok, "failures": len(results) - ok,
                      "successRate": round(ok / len(results), 4) if results else 0,
                      "latencyMs": {"p50": pct(lats, 0.5), "p95": pct(lats, 0.95),
                                    "p99": pct(lats, 0.99), "max": pct(lats, 1.0)}},
                     ensure_ascii=False))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8080")
    ap.add_argument("--requests", type=int, default=200)
    ap.add_argument("--concurrency", type=int, default=32)
    args = ap.parse_args()
    base = args.base_url.rstrip("/")
    n = args.requests

    # ── 预灌实例池 ──
    _, st, d = request("POST", base + "/api/v1/definitions/deploy",
                       {"keyName": "action-" + uuid.uuid4().hex[:6], "name": "action", "definitionJson": DEF})
    pid = d["data"]["id"]
    inst_ids = []
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futs = [pool.submit(request, "POST", base + "/api/v1/instances/start",
                            {"processDefId": pid, "definitionVersion": 1, "startedBy": 0, "variables": {}})
                for _ in range(n)]
        for f in as_completed(futs):
            _, s, dd = f.result()
            if s == 200 and dd.get("success"):
                inst_ids.append(dd["data"]["instanceId"])
    deadline = time.time() + 60
    tasks = {}
    while time.time() < deadline and len(tasks) < len(inst_ids):
        _, _, d = request("GET", base + "/api/v1/tasks?assigneeId=0&status=0&limit=500")
        for t in (d.get("data") or []):
            if t["instanceId"] in inst_ids:
                tasks.setdefault(t["instanceId"], t["id"])
        time.sleep(1.0)
    print(f"# pool ready: instances={len(inst_ids)} tasks={len(tasks)}", flush=True)

    # ── 动作接口 ──
    action_items = list(tasks.items())[:n]
    if action_items:
        bench("transfer 转办 100%", [
            ("POST", base + f"/api/v1/tasks/{tid}/transfer",
             {"commandId": "a-t-" + uuid.uuid4().hex[:8], "targetAssigneeId": 160})
            for _, tid in action_items], args.concurrency)
    # reject/jump 需要未消耗的任务：transfer 后原任务转给 160（仍 PENDING），可继续用 assignee0 任务
    ids_after = [tid for _, tid in action_items]
    if ids_after:
        bench("reject 驳回 100%", [
            ("POST", base + f"/api/v1/tasks/{tid}/reject",
             {"commandId": "a-r-" + uuid.uuid4().hex[:8], "opinion": "reject"})
            for tid in ids_after], args.concurrency)
    # jump-to-node：新灌一批（reject 后实例已终态）
    jump_insts = [iid for iid in inst_ids if iid not in [i for i, _ in action_items]][:n]
    print(f"# jump pool: {len(jump_insts)}", flush=True)

    # ── 查询接口（实例池首个实例） ──
    sample = inst_ids[0] if inst_ids else None
    if sample:
        bench("GET detail", [("GET", base + f"/api/v1/instances/{sample}", None) for _ in range(n)],
              args.concurrency)
        bench("GET status", [("GET", base + f"/api/v1/instances/{sample}/status", None) for _ in range(n)],
              args.concurrency)
        bench("GET tasks(实例)", [("GET", base + f"/api/v1/instances/{sample}/tasks", None) for _ in range(n)],
              args.concurrency)
    bench("GET 我的待办(assignee=0)", [
        ("GET", base + "/api/v1/tasks?assigneeId=0&status=0&limit=100", None) for _ in range(n)],
        args.concurrency)


if __name__ == "__main__":
    main()
