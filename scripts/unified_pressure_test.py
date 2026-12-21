#!/usr/bin/env python3
"""统一测试用例（docs/testing/test-plan.md）性能压测脚本。

模式：
  --mode start     压测 ASYNC 流程启动（统一启动载荷，P-01/P-02）
  --mode approve   先批量启动，再并发审批首节点任务（P-03 审批链）
  --mode strong    压测 MYSQL 强一致启动（P-04，需服务端 WORKFLOW_STORAGE_ACK_MODE=MYSQL）

每次运行前先执行 scripts/mysql_status_sampler.py --net-test 记录链路基线；
链路吞吐低于 1MB/s 时结果不能作为数据库容量结论。

示例：
  python3 scripts/unified_pressure_test.py --base-url http://127.0.0.1:8080 \
      --mode start --requests 500 --concurrency 32
  python3 scripts/unified_pressure_test.py --mode approve-only --duration-s 60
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


_thread_connections = threading.local()
_DEFAULT_HEADERS = {
    "X-Tenant-Id": resolve_tenant_id(),
    "X-Operator-Id": "0",
}

# 统一启动载荷（与 ApplicationBenchmarkWorkload 同构：实例+节点+流转+事件+快照）
COUNTERSIGN_DEFINITION = json.dumps({
    "processDefId": 1,
    "version": 1,
    "startNodeKey": "start",
    "nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "cs"}]},
        {"key": "cs", "type": "APPROVAL", "strategy": "COUNTERSIGN",
         "assignees": [0, 88],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []},
    ],
})


def post_json(url: str, payload: dict, timeout: float) -> tuple[float, int, str, dict]:
    parsed = urlsplit(url)
    path = parsed.path or "/"
    connection_key = (parsed.scheme, parsed.netloc)
    started = time.perf_counter_ns()
    try:
        connection = getattr(_thread_connections, "connection", None)
        if connection is None or getattr(_thread_connections, "key", None) != connection_key:
            if connection is not None:
                connection.close()
            connection = http.client.HTTPConnection(parsed.netloc, timeout=timeout)
            _thread_connections.connection = connection
            _thread_connections.key = connection_key
        body = json.dumps(payload).encode()
        connection.request("POST", path, body=body,
                           headers={"Content-Type": "application/json", "Connection": "keep-alive", **_DEFAULT_HEADERS})
        response = connection.getresponse()
        parsed_body = json.loads(response.read().decode())
        elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
        return elapsed_ms, response.status, "" if parsed_body.get("success") else str(parsed_body), parsed_body
    except (OSError, TimeoutError, json.JSONDecodeError) as error:
        connection = getattr(_thread_connections, "connection", None)
        if connection is not None:
            connection.close()
        _thread_connections.connection = None
        _thread_connections.key = None
        elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
        return elapsed_ms, 599, str(error), {}


def percentile(values: list[float], ratio: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(len(ordered) * ratio + 0.999999) - 1))
    return ordered[index]


def deploy(base_url: str, timeout: float) -> int:
    key = "pressure-" + str(uuid.uuid4())[:8]
    _, status, error, body = post_json(base_url.rstrip("/") + "/api/v1/definitions/deploy", {
        "keyName": key, "name": "unified pressure", "definitionJson": COUNTERSIGN_DEFINITION,
    }, timeout)
    if status != 200 or error:
        raise SystemExit(f"deploy failed: status={status} error={error}")
    return int(body["data"]["id"])


def run(url: str, payloads: list[dict], concurrency: int, timeout: float,
        label: str) -> None:
    started = time.perf_counter()
    results = []
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(post_json, url, payload, timeout) for payload in payloads]
        for future in as_completed(futures):
            results.append(future.result())
    elapsed = time.perf_counter() - started
    latencies = [item[0] for item in results]
    successes = sum(1 for _, status, error, _ in results if status == 200 and not error)
    failures = len(results) - successes
    print(json.dumps({
        "label": label,
        "requests": len(results),
        "concurrency": concurrency,
        "elapsedSeconds": round(elapsed, 3),
        "throughputPerSecond": round(len(results) / elapsed, 2),
        "successes": successes,
        "failures": failures,
        "successRate": round(successes / len(results), 4) if results else 0,
        "latencyMs": {
            "p50": round(percentile(latencies, 0.50), 2) if latencies else 0,
            "p95": round(percentile(latencies, 0.95), 2) if latencies else 0,
            "p99": round(percentile(latencies, 0.99), 2) if latencies else 0,
            "max": round(max(latencies), 2) if latencies else 0,
        },
        "sampleErrors": [error for _, _, error, _ in results if error][:5],
    }, ensure_ascii=False))
    if failures:
        raise SystemExit(1)


def get_json(url: str, timeout: float) -> tuple[float, int, str, dict]:
    parsed = urlsplit(url)
    connection_key = (parsed.scheme, parsed.netloc)
    started = time.perf_counter_ns()
    try:
        connection = getattr(_thread_connections, "connection", None)
        if connection is None or getattr(_thread_connections, "key", None) != connection_key:
            if connection is not None:
                connection.close()
            connection = http.client.HTTPConnection(parsed.netloc, timeout=timeout)
            _thread_connections.connection = connection
            _thread_connections.key = connection_key
        connection.request("GET", parsed.path + ("?" + parsed.query if parsed.query else ""),
                           headers={"Connection": "keep-alive", **_DEFAULT_HEADERS})
        response = connection.getresponse()
        parsed_body = json.loads(response.read().decode())
        elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
        return elapsed_ms, response.status, "" if parsed_body.get("success") else str(parsed_body), parsed_body
    except (OSError, TimeoutError, json.JSONDecodeError) as error:
        connection = getattr(_thread_connections, "connection", None)
        if connection is not None:
            connection.close()
        _thread_connections.connection = None
        _thread_connections.key = None
        elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
        return elapsed_ms, 599, str(error), {}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=None,
                        help="服务地址（默认取 WORKFLOW_BASE_URL，否则 http://127.0.0.1:8080）")
    parser.add_argument("--mode", choices=["start", "approve", "strong", "approve-only", "add-sign"], default="start")
    parser.add_argument("--requests", type=int, default=500)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--process-def-id", type=int, default=0)
    parser.add_argument("--version", type=int, default=1)
    parser.add_argument("--duration-s", type=int, default=0,
                        help="长时循环压测时长（秒）；approve-only/add-sign 缺省 30s")
    args = parser.parse_args()

    base = resolve_base_url(args.base_url)
    process_def_id = args.process_def_id
    if process_def_id == 0:
        process_def_id = deploy(base, args.timeout)
        print(f"# deployed unified definition processDefId={process_def_id}", flush=True)

    if args.mode in ("approve-only", "add-sign"):
        duration_s = args.duration_s if args.duration_s > 0 else 30
        run_interface_long(base, args.mode, args.concurrency, args.timeout, duration_s, args.version)
        return

    if args.duration_s > 0:
        run_long(base, args.mode, args.requests, args.concurrency, args.timeout,
                 args.duration_s, args.version, process_def_id)
        return

    if args.mode in ("start", "strong"):
        payloads = [{
            "processDefId": process_def_id,
            "definitionVersion": args.version,
            "startedBy": 0,
            "variables": {"unified": True, "sequence": index},
        } for index in range(args.requests)]
        run(base + "/api/v1/instances/start", payloads, args.concurrency, args.timeout,
            f"P-{'01' if args.mode == 'start' else '04'} {args.mode}")

    elif args.mode == "approve":
        start_payloads = [{
            "processDefId": process_def_id,
            "definitionVersion": args.version,
            "startedBy": 0,
            "variables": {"unified": True, "sequence": index},
        } for index in range(args.requests)]
        run(base + "/api/v1/instances/start", start_payloads, args.concurrency, args.timeout,
            "P-03 start phase")
        # 等待统一会签节点任务落库并取 taskId
        tasks: list[dict] = []
        deadline = time.time() + 60
        while time.time() < deadline:
            _, status, error, body = get_json(
                base + f"/api/v1/tasks?processDefId={process_def_id}&assigneeId=0&status=0&limit=500",
                args.timeout)
            if status == 200 and not error and body.get("data"):
                tasks = body["data"]
                if len(tasks) >= args.requests:
                    break
            time.sleep(1.0)
        if len(tasks) < args.requests:
            print(f"# insufficient pending tasks: {len(tasks)}", file=__import__("sys").stderr)
            raise SystemExit(2)
        tasks = tasks[: args.requests]

        def approve_one(entry: tuple[dict, int]) -> tuple[float, int, str, dict]:
            task, index = entry
            payload = {"commandId": f"pressure-approve-{index}-{uuid.uuid4().hex[:6]}", "opinion": "pressure"}
            return post_json(base + f"/api/v1/tasks/{task['id']}/approve", payload, args.timeout)

        started = time.perf_counter()
        results = []
        with ThreadPoolExecutor(max_workers=args.concurrency) as executor:
            futures = [executor.submit(approve_one, (task, index))
                       for index, task in enumerate(tasks)]
            for future in as_completed(futures):
                results.append(future.result())
        elapsed = time.perf_counter() - started
        latencies = [item[0] for item in results]
        successes = sum(1 for _, status, error, _ in results if status == 200 and not error)
        print(json.dumps({
            "label": "P-03 approve phase",
            "requests": len(results),
            "concurrency": args.concurrency,
            "elapsedSeconds": round(elapsed, 3),
            "throughputPerSecond": round(len(results) / elapsed, 2),
            "successes": successes,
            "failures": len(results) - successes,
            "successRate": round(successes / len(results), 4) if results else 0,
            "latencyMs": {
                "p50": round(percentile(latencies, 0.50), 2) if latencies else 0,
                "p95": round(percentile(latencies, 0.95), 2) if latencies else 0,
                "p99": round(percentile(latencies, 0.99), 2) if latencies else 0,
                "max": round(max(latencies), 2) if latencies else 0,
            },
        }, ensure_ascii=False))
        if successes != len(results):
            raise SystemExit(1)


# ---------- 长时循环模式（真实接口压测，时长驱动） ----------

def run_long(base: str, mode: str, requests: int, concurrency: int, timeout: float,
             duration_s: int, version: int, process_def_id: int) -> None:
    """循环执行 start（与 approve）直到时长耗尽，实时输出窗口吞吐与延迟。"""
    import time as _t
    print(f"# long-running processDefId={process_def_id} mode={mode}", flush=True)
    start_url = base + "/api/v1/instances/start"
    approve_url = base + "/api/v1/tasks/"
    deadline = _t.time() + duration_s
    window_start = _t.time()
    window_done = 0
    window_lat = []
    total_done = 0
    errors = 0
    next_id = 0

    def make_start_payload(i: int) -> dict:
        return {"processDefId": process_def_id, "definitionVersion": version,
                "startedBy": 0, "variables": {"unified": True, "sequence": i}}

    def do_start(i: int):
        nonlocal errors
        lat, status, err, _ = post_json(start_url, make_start_payload(i), timeout)
        if status != 200 or err:
            errors += 1
        return lat

    def do_approve(task_id: str, i: int):
        nonlocal errors
        lat, status, err, _ = post_json(approve_url + str(task_id) + "/approve",
                                        {"commandId": f"long-approve-{i}-{uuid.uuid4().hex[:6]}", "opinion": "p"},
                                        timeout)
        if status != 200 or err:
            errors += 1
        return lat

    while _t.time() < deadline:
        batch = min(requests, 500)
        i0 = next_id
        next_id += batch
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futs = [pool.submit(do_start, i0 + k) for k in range(batch)]
            for f in futs:
                window_lat.append(f.result())
            window_done += batch
            total_done += batch
            # approve 阶段：轮询取待办任务（本定义会签节点 assignee=0）
            task_ids = []
            task_deadline = _t.time() + 20
            while _t.time() < task_deadline and len(task_ids) < batch:
                _, st, er, body = get_json(
                    base + f"/api/v1/tasks?processDefId={process_def_id}&assigneeId=0&status=0&limit=500",
                    timeout)
                if st == 200 and not er and body.get("data"):
                    task_ids = [t["id"] for t in body["data"] if t.get("assigneeId") == 0]
                    if len(task_ids) >= batch:
                        break
                _t.sleep(1.0)
            if mode == "approve" and task_ids:
                take = task_ids[:batch]
                afuts = [pool.submit(do_approve, str(tid), i0 + k) for k, tid in enumerate(take)]
                for f in afuts:
                    window_lat.append(f.result())
                window_done += len(take)
                total_done += len(take)
        # 每 ~10 秒输出窗口
        now = _t.time()
        if now - window_start >= 10:
            span = now - window_start
            lat_sorted = sorted(window_lat)
            p50 = lat_sorted[min(len(lat_sorted) - 1, int(len(lat_sorted) * 0.5))]
            p95 = lat_sorted[min(len(lat_sorted) - 1, int(len(lat_sorted) * 0.95))]
            p99 = lat_sorted[min(len(lat_sorted) - 1, int(len(lat_sorted) * 0.99))]
            print(json.dumps({"windowSeconds": round(span, 1),
                              "ops": window_done, "throughputPerSecond": round(window_done / span, 2),
                              "successRate": round(1 - errors / max(1, window_done), 4),
                              "latencyMs": {"p50": round(p50, 2), "p95": round(p95, 2), "p99": round(p99, 2)}},
                             ensure_ascii=False), flush=True)
            window_start = now
            window_done = 0
            window_lat = []
            errors = 0
    print(json.dumps({"label": "long-running total", "ops": total_done,
                      "durationSeconds": duration_s}, ensure_ascii=False), flush=True)


def run_interface_long(base: str, mode: str, concurrency: int, timeout: float,
                       duration_s: int, version: int) -> None:
    """审批/加签接口专项长时压测：循环【预灌实例 → 纯接口压测】，分阶段计时。
    approve-only：预灌 start → 查询 assignee=0 待办 → 并发 approve（任务被消费，不累积）
    add-sign   ：预灌 start → 查询待办 → 并发 add-sign(AFTER)（任务保留，可重复加签）
    TPS 只统计接口阶段（预灌不计入），每 ~10s 输出窗口吞吐/延迟/成功率。"""
    import time as _t
    process_def_id = deploy(base, timeout)
    print(f"# interface-long deployed processDefId={process_def_id} mode={mode}", flush=True)
    start_url = base + "/api/v1/instances/start"
    approve_url = base + "/api/v1/tasks/"
    addsign_url = base + "/api/v1/instances/"
    deadline = _t.time() + duration_s
    round_seq = 0

    def do_start(i: int) -> tuple[float, int, str]:
        lat, status, err, _ = post_json(start_url, {
            "processDefId": process_def_id, "definitionVersion": version,
            "startedBy": 0, "variables": {"unified": True, "seq": i}}, timeout)
        return lat, status, err

    def do_approve(task_id: int, i: int) -> tuple[float, int, str]:
        lat, status, err, _ = post_json(approve_url + str(task_id) + "/approve",
                                        {"commandId": f"ia-approve-{i}-{uuid.uuid4().hex[:6]}", "opinion": "a"}, timeout)
        return lat, status, err

    def do_addsign(instance_id: int, task_id: int, i: int) -> tuple[float, int, str]:
        lat, status, err, _ = post_json(addsign_url + str(instance_id) + "/add-sign",
                                        {"commandId": f"ia-addsign-{i}-{uuid.uuid4().hex[:6]}",
                                         "targetAssigneeId": 88, "position": "AFTER", "taskId": task_id}, timeout)
        return lat, status, err

    window_start = _t.time()
    window_lat = []
    window_err = 0
    total_ops = 0

    def emit(now: float):
        nonlocal window_start, window_lat, window_err, total_ops
        span = now - window_start
        if span < 5 or not window_lat:
            return
        lat_sorted = sorted(window_lat)
        def pct(r):
            return lat_sorted[min(len(lat_sorted) - 1, int(len(lat_sorted) * r))]
        print(json.dumps({"windowSeconds": round(span, 1), "ops": len(window_lat),
                          "throughputPerSecond": round(len(window_lat) / span, 2),
                          "successRate": round(1 - window_err / max(1, len(window_lat)), 4),
                          "latencyMs": {"p50": round(pct(0.5), 2), "p95": round(pct(0.95), 2),
                                        "p99": round(pct(0.99), 2)}}, ensure_ascii=False), flush=True)
        window_start = now
        window_lat = []
        window_err = 0

    while _t.time() < deadline:
        # 预灌阶段（不计 TPS）
        preload = 50 if mode == "approve-only" else 30
        pre_ids = []
        with ThreadPoolExecutor(max_workers=min(concurrency, 32)) as pool:
            futs = [pool.submit(do_start, round_seq * 1000 + k) for k in range(preload)]
            for f in futs:
                f.result()
        round_seq += 1
        # 等待任务落库
        tasks_pairs = []
        task_deadline = _t.time() + 25
        while _t.time() < task_deadline and len(tasks_pairs) < preload:
            _, st, er, body = get_json(
                base + f"/api/v1/tasks?processDefId={process_def_id}&assigneeId=0&status=0&limit=500",
                timeout)
            if st == 200 and not er and body.get("data"):
                tasks_pairs = [(t["instanceId"], t["id"]) for t in body["data"]
                               if t.get("assigneeId") == 0]
                if len(tasks_pairs) >= preload:
                    break
            _t.sleep(1.0)
        if not tasks_pairs:
            continue
        # 接口阶段（计时）
        batch = tasks_pairs[:preload * 4]
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            if mode == "approve-only":
                futs = [pool.submit(do_approve, int(tid), round_seq * 10000 + k)
                        for k, (_, tid) in enumerate(batch)]
            else:
                futs = [pool.submit(do_addsign, int(iid), int(tid), round_seq * 10000 + k)
                        for k, (iid, tid) in enumerate(batch[:preload])]
            for f in futs:
                lat, status, err = f.result()
                window_lat.append(lat)
                if status != 200 or err:
                    window_err += 1
                total_ops += 1
        emit(_t.time())
    print(json.dumps({"label": f"interface-long {mode} total", "ops": total_ops,
                      "durationSeconds": duration_s}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
