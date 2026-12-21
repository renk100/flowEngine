#!/usr/bin/env python3
"""长时稳态压测（1-2 分钟）：真实引擎持续吞吐，无脚本节流。

与 unified_pressure_test.py 的 run_long 不同：负载循环内不夹带任务轮询死等；
approve 模式的任务池由后台线程用 pending-feed 内存源（1ms）增量供给。

用法:
  python3 scripts/sustained_pressure_test.py --mode start --duration-s 90 --concurrency 32
  python3 scripts/sustained_pressure_test.py --mode approve --duration-s 90 --concurrency 32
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
COUNTERSIGN_DEF = json.dumps({
    "processDefId": 1, "version": 1, "startNodeKey": "start",
    "nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "cs"}]},
        {"key": "cs", "type": "APPROVAL", "strategy": "COUNTERSIGN",
         "assignees": [0, 88],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []},
    ]
})
# approve 模式专用小载入：用 OR_SIGN 单任务节点，approve 一次即完成
APPROVE_DEF = json.dumps({
    "processDefId": 1, "version": 1, "startNodeKey": "start",
    "nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [0],
         "edges": [{"target": "end"}]},
        {"key": "end", "type": "END", "edges": []},
    ]
})


def conn_for(netloc):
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
        c = conn_for(p.netloc)
        body = json.dumps(payload).encode() if payload is not None else None
        path = p.path + ("?" + p.query if p.query else "")
        c.request(method, path, body=body,
                  headers={"Content-Type": "application/json", "Connection": "keep-alive", **_DEFAULT_HEADERS})
        r = c.getresponse()
        d = json.loads(r.read().decode())
        return (time.perf_counter_ns() - st) / 1_000_000, r.status, d
    except Exception as e:
        c = getattr(_conn, "c", None)
        if c is not None:
            c.close()
        _conn.c = None
        _conn.key = None
        return (time.perf_counter_ns() - st) / 1_000_000, 599, {"success": False, "message": str(e)}


class WindowStats:
    def __init__(self):
        self.lock = threading.Lock()
        self.started = time.perf_counter()
        self.lat = []
        self.err = 0
        self.ok = 0

    def record(self, ms, ok):
        with self.lock:
            self.lat.append(ms)
            if ok:
                self.ok += 1
            else:
                self.err += 1

    def drain(self, span_s):
        with self.lock:
            lat, err, ok = list(self.lat), self.err, self.ok
            self.lat.clear()
            self.err = 0
            self.ok = 0
            self.started = time.perf_counter()
        lat.sort()
        def q(r):
            return round(lat[min(len(lat) - 1, int(len(lat) * r))], 2) if lat else 0
        return {"ops": len(lat), "throughputPerSecond": round(len(lat) / span_s, 1),
                "successRate": round(ok / max(1, len(lat)), 4),
                "latencyMs": {"p50": q(0.5), "p95": q(0.95), "p99": q(0.99)}}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=None,
                    help="服务地址（默认取 WORKFLOW_BASE_URL，否则 http://127.0.0.1:8080）")
    ap.add_argument("--mode", choices=["start", "approve"], required=True)
    ap.add_argument("--duration-s", type=int, default=90)
    ap.add_argument("--concurrency", type=int, default=32)
    ap.add_argument("--batch", type=int, default=512)
    args = ap.parse_args()
    base = resolve_base_url(args.base_url)

    _, deploy_status, deploy_d = request("POST", base + "/api/v1/definitions/deploy", {
        "keyName": ("sus-start-" if args.mode == "start" else "sus-approve-") + uuid.uuid4().hex[:6],
        "name": "sustained", "definitionJson": APPROVE_DEF if args.mode == "approve" else COUNTERSIGN_DEF})
    if deploy_status != 200 or not deploy_d.get("success"):
        raise SystemExit(f"deploy failed: status={deploy_status} {json.dumps(deploy_d, ensure_ascii=False)}")
    d = deploy_d
    pid = d["data"]["id"]
    print(f"# sustained {args.mode} processDefId={pid} duration={args.duration_s}s concurrency={args.concurrency}",
          flush=True)

    stats = WindowStats()
    deadline = time.perf_counter() + args.duration_s
    next_id = 0
    task_pool = []          # approve 模式任务池
    pool_lock = threading.Lock()
    since_id = 0
    # 后台补池线程：持续 start + pending-feed 增量收任务（不进负载统计）
    if args.mode == "approve":
        def feeder():
            nonlocal next_id, since_id
            started_instances = set()
            while time.perf_counter() < deadline:
                # ① 补 start（每批 64 个，产生 64 个 assignee=0 任务）
                seq0 = next_id
                next_id += 64
                with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
                    futs = [pool.submit(request, "POST", base + "/api/v1/instances/start",
                                        {"processDefId": pid, "definitionVersion": 1,
                                         "startedBy": 0, "variables": {"seq": seq0 + k},
                                         "businessKey": "sus-" + uuid.uuid4().hex})
                            for k in range(64)]
                    for f in as_completed(futs):
                        _, st, d = f.result()
                        if st == 200 and d.get("success") and d.get("data"):
                            started_instances.add(d["data"]["instanceId"])
                # ② pending-feed 增量取任务 ID（1ms 内存源）；只认本定义本轮启动的实例
                _, _, feed = request("GET",
                                     base + f"/api/v1/tasks/pending-feed?sinceId={since_id}&limit=5000")
                if feed.get("success"):
                    items = feed.get("data") or {}
                    tasks = items.get("tasks") or []
                    with pool_lock:
                        for t in tasks:
                            if t.get("instanceId") not in started_instances:
                                continue
                            if t["taskId"] not in task_pool:
                                task_pool.append(t["taskId"])
                    if tasks:
                        since_id = max(since_id, max(t["taskId"] for t in tasks))

        threading.Thread(target=feeder, daemon=True).start()

    while time.perf_counter() < deadline:
        if args.mode == "start":
            batch = args.batch
            seq0 = next_id
            next_id += batch
            with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
                futs = [pool.submit(request, "POST", base + "/api/v1/instances/start",
                                    {"processDefId": pid, "definitionVersion": 1,
                                     "startedBy": 0, "variables": {"seq": seq0 + k},
                                     "businessKey": "sus-" + uuid.uuid4().hex})
                        for k in range(batch)]
                for f in as_completed(futs):
                    ms, st, d = f.result()
                    stats.record(ms, st == 200 and d.get("success"))
        else:
            # approve：从任务池取一批并发 approve；池不满则等 feeder
            with pool_lock:
                take = list(task_pool[:args.batch])
                del task_pool[:len(take)]
            if len(take) < 16:
                time.sleep(0.05)
                continue
            with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
                futs = [pool.submit(request, "POST", base + f"/api/v1/tasks/{tid}/approve",
                                    {"commandId": "sa-" + uuid.uuid4().hex[:8], "opinion": "ok"})
                        for tid in take]
                for f in as_completed(futs):
                    ms, st, d = f.result()
                    stats.record(ms, st == 200 and d.get("success"))
        # 每 10 秒窗口输出
        now = time.perf_counter()
        span = now - stats.started
        if span >= 10:
            print(json.dumps({"windowSeconds": round(span, 1), **stats.drain(span)},
                             ensure_ascii=False), flush=True)
    span = time.perf_counter() - stats.started
    if span >= 3:
        print(json.dumps({"windowSeconds": round(span, 1), **stats.drain(span)}, ensure_ascii=False),
              flush=True)


if __name__ == "__main__":
    main()
