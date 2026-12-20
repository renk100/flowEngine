#!/usr/bin/env python3
"""读接口基线：9 个查询端点 × 可配置并发/时长（默认 100 并发 × 15s）。"""
import argparse
import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(__file__))
from wf_perf_lib import (BASE_URL, ResourceSampler, dbq, deploy, drain_backlog, get, reset_db,
                         save_result, server_pid, start_instances, summarize, wait_tasks)

PID = int(server_pid() or 0)
RESULTS = {"meta": {"base": BASE_URL, "pid": PID, "date": time.strftime("%Y-%m-%d %H:%M:%S")}}


def bench_read(label, path_fn, instances, concurrency, duration=15):
    """基于已准备实例池持续并发 GET，统计吞吐与延迟分位数。"""
    stop = threading.Event()
    results = []
    cursor = {"next": 0}
    cursor_lock = threading.Lock()

    def worker():
        while not stop.is_set():
            with cursor_lock:
                index = cursor["next"]
                cursor["next"] += 1
            inst = instances[index % len(instances)]
            results.append(get(path_fn(inst)))

    sampler = ResourceSampler(PID, 5.0)
    with sampler:
        threads = [threading.Thread(target=worker, daemon=True) for _ in range(concurrency)]
        for thread in threads:
            thread.start()
        time.sleep(duration)
        stop.set()
        for thread in threads:
            thread.join(timeout=5)
    summary = summarize(results)
    summary.update({"op": label, "concurrency": concurrency, "duration_s": duration,
                    "tps": round(summary["fired"] / duration, 1),
                    "resources": sampler.summary()})
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    RESULTS[label] = summary
    return summary


def main():
    parser = argparse.ArgumentParser(description="flowEngine 读接口基线压测")
    parser.add_argument("--duration", type=float, default=15.0, help="每个读端点持续秒数（默认 15）")
    parser.add_argument("--concurrency", type=int, default=100, help="并发线程数（默认 100）")
    parser.add_argument("--instances", type=int, default=500, help="预备读样本实例数（默认 500）")
    parser.add_argument("--no-reset", action="store_true",
                        help="不重置数据库（仅共享库/复用已有数据时使用；默认会清空隔离压测库）")
    args = parser.parse_args()

    preflight = get("/api/v1/cluster/identity")
    if preflight[1] != 200:
        print(f"应用不可达：{BASE_URL}（status={preflight[1]}）", flush=True)
        sys.exit(2)
    print("== 读接口基线", flush=True)
    if not args.no_reset:
        reset_db()
    defid = deploy("serial1")
    instance_count = max(1, args.instances)
    start_instances(defid, instance_count, concurrency=min(100, instance_count))
    wait_tasks(instance_count)
    drain_backlog(60)
    pool_limit = min(100, instance_count)
    instances = [r[0] for r in dbq(
        "SELECT id FROM process_instance WHERE process_def_id=%s ORDER BY id LIMIT %s",
        (defid, pool_limit))]
    print(f"预备 {len(instances)} 实例", flush=True)
    if not instances:
        print("没有可分片查询的实例", flush=True)
        sys.exit(2)
    for label, path_fn in [("q-status", lambda i: f"/api/v1/instances/{i}/status"),
                           ("q-detail", lambda i: f"/api/v1/instances/{i}"),
                           ("q-current-nodes", lambda i: f"/api/v1/instances/{i}/current-nodes"),
                           ("q-variables", lambda i: f"/api/v1/instances/{i}/variables"),
                           ("q-records", lambda i: f"/api/v1/instances/{i}/records"),
                           ("q-tasks", lambda i: f"/api/v1/instances/{i}/tasks"),
                           ("q-pending-feed", lambda i: "/api/v1/tasks/pending-feed?sinceId=0&limit=5000"),
                           ("q-tasks-by-assignee", lambda i: "/api/v1/tasks?assigneeId=0&status=0"),
                           ("q-def-instances", lambda i: f"/api/v1/definitions/{defid}/instances")]:
        try:
            bench_read(label, path_fn, instances, args.concurrency, args.duration)
        except Exception as error:
            print(f"[{label}] FAILED: {error}", flush=True)
            RESULTS[label] = {"op": label, "error": str(error)[:200], "status": "测试无法执行"}
    save_result("reads", RESULTS)
    print("== 读基线完成", flush=True)


if __name__ == "__main__":
    main()
