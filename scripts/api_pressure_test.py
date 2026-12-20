#!/usr/bin/env python3
"""真实 HTTP 接口压力测试：统计流程启动接口吞吐和延迟分位数。

脚本使用线程内 HTTP keep-alive；每请求新建 TCP 连接会把客户端建连成本误算到
服务端 P95/P99，不能作为应用吞吐结论。
"""

import argparse
import http.client
import json
import statistics
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlsplit

from test_definitions import deploy_definition, resolve_base_url

# 默认压测定义：单人审批单节点，未指定 --process-def-id 时运行时临时部署，避免依赖库中固定业务定义。
TEMP_DEF = {
    "processDefId": 0, "version": 1, "startNodeKey": "start", "transitionMode": "SYNC",
    "nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [0],
         "edges": [{"target": "end"}]},
        {"key": "end", "type": "END", "edges": []},
    ],
}


_thread_connections = threading.local()


def post_json(url: str, payload: dict, timeout: float) -> tuple[float, int, str]:
    """在线程内复用 HTTP 连接发送 JSON，返回耗时毫秒、HTTP 状态和错误摘要。

    每个请求新建 TCP 连接会把客户端握手、端口分配和连接关闭成本混入服务端
    P95/P99。一个连接只由一个压测线程使用，既避免共享连接的锁竞争，也更接近
    真实连接池客户端的请求模型。
    """
    parsed = urlsplit(url)
    path = parsed.path or "/"
    if parsed.query:
        path += "?" + parsed.query
    connection_key = (parsed.scheme, parsed.netloc)
    started = time.perf_counter_ns()
    try:
        connection = getattr(_thread_connections, "connection", None)
        if connection is None or getattr(_thread_connections, "key", None) != connection_key:
            if connection is not None:
                connection.close()
            if parsed.scheme == "https":
                connection = http.client.HTTPSConnection(parsed.netloc, timeout=timeout)
            else:
                connection = http.client.HTTPConnection(parsed.netloc, timeout=timeout)
            _thread_connections.connection = connection
            _thread_connections.key = connection_key
        request_body = json.dumps(payload).encode()
        connection.request("POST", path, body=request_body,
                           headers={"Content-Type": "application/json", "Connection": "keep-alive"})
        response = connection.getresponse()
        body = json.loads(response.read().decode())
        elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
        return elapsed_ms, response.status, "" if body.get("success") else str(body)
    except (OSError, TimeoutError, json.JSONDecodeError) as error:
        connection = getattr(_thread_connections, "connection", None)
        if connection is not None:
            connection.close()
        _thread_connections.connection = None
        _thread_connections.key = None
        elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
        return elapsed_ms, 599, str(error)


def percentile(values: list[float], ratio: float) -> float:
    """使用最近秩法计算延迟分位数。"""
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(len(ordered) * ratio + 0.999999) - 1))
    return ordered[index]


def main() -> None:
    parser = argparse.ArgumentParser(description="实例启动接口 HTTP 压测（未指定定义时自动部署临时定义）")
    parser.add_argument("--base-url", default=None,
                        help="服务地址（默认取 WORKFLOW_BASE_URL，否则 http://127.0.0.1:8080）")
    parser.add_argument("--process-def-id", type=int, default=None,
                        help="复用已有流程定义 ID；不指定时运行时部署临时定义")
    parser.add_argument("--version", type=int, default=None, help="定义版本（缺省取部署结果或 1）")
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--timeout", type=float, default=15.0)
    args = parser.parse_args()

    base = resolve_base_url(args.base_url)
    if args.process_def_id is None:
        def_id, deployed_version = deploy_definition(
            base, "api-pressure-" + uuid.uuid4().hex[:8], "临时启动压测定义", TEMP_DEF)
        version = args.version if args.version is not None else deployed_version
        print(f"[deploy] 临时压测定义 processDefId={def_id} version={version}", file=sys.stderr)
    else:
        def_id = args.process_def_id
        version = args.version if args.version is not None else 1

    url = base.rstrip("/") + "/api/v1/instances/start"
    started = time.perf_counter()
    results = []
    with ThreadPoolExecutor(max_workers=args.concurrency) as executor:
        futures = [executor.submit(post_json, url, {
            "processDefId": def_id,
            "definitionVersion": version,
            "startedBy": 0,
            "variables": {"pressureTest": True, "sequence": index},
        }, args.timeout) for index in range(args.requests)]
        for future in as_completed(futures):
            results.append(future.result())
    elapsed = time.perf_counter() - started

    latencies = [item[0] for item in results]
    successes = sum(1 for _, status, error in results if status == 200 and not error)
    failures = len(results) - successes
    print(json.dumps({
        "requests": len(results),
        "concurrency": args.concurrency,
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
        "sampleErrors": [error for _, _, error in results if error][:5],
    }, ensure_ascii=False))
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
