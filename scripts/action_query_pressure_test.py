#!/usr/bin/env python3
"""动作接口矩阵压测 + 查询接口压测（统一报告格式）。

动作接口（每个动作独立实例池，互不干扰）：
  transfer / reject / jump-to-node / withdraw
查询接口（基于实例池样本）：
  GET instances/{id} / status / tasks / tasks?assigneeId=0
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

from test_definitions import resolve_base_url, resolve_tenant_id

_conn = threading.local()
_DEFAULT_HEADERS = {
    "X-Tenant-Id": resolve_tenant_id(),
    "X-Operator-Id": "0",
}
DEF = json.dumps({
    "processDefId": 0, "version": 1, "startNodeKey": "start",
    "nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0, 88],
         "edges": [{"target": "a2"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "a2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [0],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []},
    ]
})


def _conn_for(netloc):
    """获取线程内复用的 keep-alive 连接。"""
    c = getattr(_conn, "c", None)
    if c is None or getattr(_conn, "key", None) != netloc:
        if c is not None:
            c.close()
        c = http.client.HTTPConnection(netloc, timeout=30)
        _conn.c = c
        _conn.key = netloc
    return c


def request(method, url, payload=None):
    """发送 HTTP JSON 请求并返回 (耗时ms, 状态码, 响应体)。"""
    p = urlsplit(url)
    path = p.path or "/"
    if p.query:
        path += "?" + p.query
    st = time.perf_counter_ns()
    try:
        c = _conn_for(p.netloc)
        body = json.dumps(payload).encode() if payload is not None else None
        headers = {"Connection": "keep-alive", **_DEFAULT_HEADERS}
        if body is not None:
            headers["Content-Type"] = "application/json"
        c.request(method, path, body=body, headers=headers)
        r = c.getresponse()
        raw = r.read().decode()
        d = json.loads(raw) if raw else {}
        if r.status != 200 or d.get("success") is False:
            return (time.perf_counter_ns() - st) / 1_000_000, r.status, d
        return (time.perf_counter_ns() - st) / 1_000_000, r.status, d
    except Exception as e:
        c = getattr(_conn, "c", None)
        if c is not None:
            c.close()
        _conn.c = None
        _conn.key = None
        return (time.perf_counter_ns() - st) / 1_000_000, 599, {"success": False, "message": str(e)}


def pct(vals, r):
    """最近秩法计算延迟分位数。"""
    vals = sorted(vals)
    return round(vals[min(len(vals) - 1, int(len(vals) * r))], 2) if vals else 0


def bench(label, jobs, concurrency):
    """并发执行 jobs=[(method, url, payload)] 并输出统一 JSON 统计。"""
    st = time.perf_counter()
    results = []
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futs = [pool.submit(request, m, u, p) for m, u, p in jobs]
        for f in as_completed(futs):
            results.append(f.result())
    elapsed = time.perf_counter() - st
    lats = [x[0] for x in results]
    ok = sum(1 for _, s, d in results if s == 200 and d.get("success"))
    print(json.dumps({"label": label, "requests": len(results), "concurrency": concurrency,
                      "elapsedSeconds": round(elapsed, 3),
                      "throughputPerSecond": round(len(results) / elapsed, 2),
                      "successes": ok, "failures": len(results) - ok,
                      "successRate": round(ok / len(results), 4) if results else 0,
                      "latencyMs": {"p50": pct(lats, 0.5), "p95": pct(lats, 0.95),
                                    "p99": pct(lats, 0.99), "max": pct(lats, 1.0)}},
                     ensure_ascii=False))
    return ok, len(results)


def start_pool(base, pid, count, concurrency):
    """并发启动 count 个实例，返回成功创建的 instanceId 列表。"""
    jobs = [("POST", base + "/api/v1/instances/start",
             {"processDefId": pid, "definitionVersion": 1, "startedBy": 0,
              "variables": {"seq": uuid.uuid4().hex},
              "businessKey": "action-" + uuid.uuid4().hex})
            for _ in range(count)]
    st = time.perf_counter()
    inst_ids = []
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futs = [pool.submit(request, m, u, p) for m, u, p in jobs]
        for f in as_completed(futs):
            _, s, d = f.result()
            if s == 200 and d.get("success"):
                inst_ids.append(d["data"]["instanceId"])
    print(f"# pool ready: instances={len(inst_ids)} elapsed={time.perf_counter() - st:.2f}s", flush=True)
    return inst_ids


def fetch_tasks(base, inst_ids, concurrency):
    """拉取每个实例的任务列表，返回 {instanceId: [task, ...]}。"""
    result = {}
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futs = {pool.submit(request, "GET", base + f"/api/v1/instances/{iid}/tasks", None): iid
                for iid in inst_ids}
        for f in as_completed(futs):
            iid = futs[f]
            _, s, d = f.result()
            if s == 200 and d.get("success"):
                result[iid] = d.get("data") or []
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=None,
                    help="服务地址（默认取 WORKFLOW_BASE_URL，否则 http://127.0.0.1:8080）")
    ap.add_argument("--requests", type=int, default=200)
    ap.add_argument("--concurrency", type=int, default=32)
    args = ap.parse_args()
    base = resolve_base_url(args.base_url)
    n = max(1, args.requests)
    c = max(1, args.concurrency)

    _, st, d = request("POST", base + "/api/v1/definitions/deploy",
                       {"keyName": "action-" + uuid.uuid4().hex[:6], "name": "action",
                        "definitionJson": DEF})
    if st != 200 or d.get("success") is False:
        raise SystemExit(f"deploy failed: status={st} body={json.dumps(d, ensure_ascii=False)[:300]}")
    pid = d["data"]["id"]

    # 三组独立实例池：transfer/reject 共用一组（不同任务），jump 与 withdraw 各一组
    base_pool = start_pool(base, pid, n, c)
    jump_pool = start_pool(base, pid, n, c)
    withdraw_pool = start_pool(base, pid, n, c)

    # 等待任务落库可见（通过实例任务查询，避免全局分页上限影响）
    task_map = {}
    deadline = time.time() + 60
    while time.time() < deadline:
        task_map = fetch_tasks(base, base_pool + jump_pool, c)
        ready = sum(1 for iid in base_pool + jump_pool if any(t.get("status") == 0 for t in task_map.get(iid, [])))
        if ready >= len(base_pool) + len(jump_pool):
            break
        time.sleep(1.0)
    print(f"# tasks ready: instances={len(task_map)}", flush=True)

    # ── 动作接口 ──
    transfer_jobs, reject_jobs = [], []
    for iid in base_pool:
        tasks = [t for t in task_map.get(iid, []) if t.get("status") == 0]
        if len(tasks) >= 2:
            transfer_jobs.append(("POST", base + f"/api/v1/tasks/{tasks[0]['id']}/transfer",
                                  {"commandId": "a-t-" + uuid.uuid4().hex[:8], "targetAssigneeId": 160}))
            reject_jobs.append(("POST", base + f"/api/v1/tasks/{tasks[1]['id']}/reject",
                                {"commandId": "a-r-" + uuid.uuid4().hex[:8], "opinion": "reject"}))
    if transfer_jobs:
        bench("transfer 转办 100%", transfer_jobs, c)
    if reject_jobs:
        bench("reject 驳回 100%", reject_jobs, c)

    jump_jobs = []
    for iid in jump_pool:
        tasks = [t for t in task_map.get(iid, []) if t.get("status") == 0]
        if tasks:
            jump_jobs.append(("POST", base + f"/api/v1/tasks/{tasks[0]['id']}/jump-to-node",
                              {"commandId": "a-j-" + uuid.uuid4().hex[:8], "targetNodeDefKey": "a2"}))
    if jump_jobs:
        bench("jump-to-node 跳转 100%", jump_jobs, c)

    withdraw_jobs = [("POST", base + f"/api/v1/instances/{iid}/withdraw",
                      {"commandId": "a-w-" + uuid.uuid4().hex[:8]})
                     for iid in withdraw_pool]
    if withdraw_jobs:
        bench("withdraw 撤回 100%", withdraw_jobs, c)

    # ── 查询接口（实例池首个实例） ──
    sample = base_pool[0] if base_pool else None
    if sample:
        bench("GET detail", [("GET", base + f"/api/v1/instances/{sample}", None) for _ in range(n)], c)
        bench("GET status", [("GET", base + f"/api/v1/instances/{sample}/status", None) for _ in range(n)], c)
        bench("GET tasks(实例)", [("GET", base + f"/api/v1/instances/{sample}/tasks", None) for _ in range(n)], c)
    bench("GET 我的待办(assignee=0)", [
        ("GET", base + "/api/v1/tasks?assigneeId=0&status=0&limit=100", None) for _ in range(n)],
        c)


if __name__ == "__main__":
    main()
