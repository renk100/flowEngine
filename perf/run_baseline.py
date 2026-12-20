#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""基线压测：对项目实际暴露的 HTTP 端点逐个测基准吞吐与延迟。

写接口在隔离数据上执行（每接口独立 reset + 预备数据），读接口并发压真实数据。
输出 perf/results/baseline-*.json。服务地址/数据库通过 WF_BASE/工作流环境变量覆盖。
"""
import argparse
import json
import os
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(__file__))
from wf_perf_lib import (BASE_URL, DEFS, ResourceSampler, deploy, drain_backlog, get,
                         post, reset_db, save_result, server_pid, start_instances, summarize,
                         wait_tasks, dbq)

PID = int(server_pid() or 0)
RESULTS = {"meta": {"base": BASE_URL, "pid": PID, "date": time.strftime("%Y-%m-%d %H:%M:%S")}}


def bench_write(label, defid, op_fn, prep, concurrency=100):
    """写接口基线：准备实例与任务 → 并发执行 op_fn(row) → 汇总指标。"""
    n = prep.get("n", 1500)
    instances = prep.get("instances", n)
    if instances:
        started = start_instances(defid, instances, concurrency=concurrency)
        assert started >= instances, f"仅启动 {started}/{instances} 个实例"
        assert wait_tasks(prep.get("tasks_needed", n)), "待办任务不足"
    pick_sql = prep.get("pick_sql")
    rows = dbq(pick_sql.format(n=n, defid=defid)) if pick_sql else []
    print(f"[{label}] 备妥 {len(rows)} 个目标, 开始 {concurrency} 并发...", flush=True)
    sampler = ResourceSampler(PID, 5.0)
    with sampler:
        t0 = time.perf_counter()
        with ThreadPoolExecutor(max_workers=concurrency) as ex:
            results = [f.result() for f in [ex.submit(op_fn, row) for row in rows]]
        elapsed = time.perf_counter() - t0
    summary = summarize(results)
    summary.update({"op": label, "concurrency": concurrency, "elapsed_s": round(elapsed, 1),
                    "tps": round(summary["fired"] / elapsed, 1) if elapsed > 0 else 0,
                    "resources": sampler.summary()})
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    RESULTS[label] = summary
    drain_backlog(60)
    return summary


def bench_read(label, path_fn, instances, concurrency, duration=15):
    """读接口基线：基于已准备的实例列表持续并发 GET。"""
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


TASK_PICK_SQL = (
    "SELECT t.id, t.instance_id FROM task_instance t JOIN process_instance p "
    "ON p.id=t.instance_id WHERE t.status=0 AND p.status=0 "
    "AND p.process_def_id = {defid} ORDER BY t.id LIMIT {n}"
)


def write_scenarios():
    """返回写接口场景列表：label、定义 key、操作函数、准备参数。"""
    return [
        ("approve", "serial1",
         lambda row: post(f"/api/v1/tasks/{row[0]}/approve",
                          {"commandId": f"bl-{row[0]}-{uuid.uuid4().hex[:6]}", "opinion": "ok"}),
         {"instances": 1500, "tasks_needed": 1500, "n": 1500, "pick_sql": TASK_PICK_SQL}),
        ("reject", "serial1",
         lambda row: post(f"/api/v1/tasks/{row[0]}/reject",
                          {"commandId": f"bl-{row[0]}-{uuid.uuid4().hex[:6]}", "opinion": "no"}),
         {"instances": 1500, "tasks_needed": 1500, "n": 1500, "pick_sql": TASK_PICK_SQL}),
        ("transfer", "serial1",
         lambda row: post(f"/api/v1/tasks/{row[0]}/transfer",
                          {"commandId": f"bl-{row[0]}-{uuid.uuid4().hex[:6]}", "targetAssigneeId": 88}),
         {"instances": 1500, "tasks_needed": 1500, "n": 1500, "pick_sql": TASK_PICK_SQL}),
        ("add-sign", "serial1",
         lambda row: post(f"/api/v1/instances/{row[1]}/add-sign",
                          {"commandId": f"bl-{row[0]}-{uuid.uuid4().hex[:6]}", "taskId": row[0],
                           "targetAssigneeId": 88, "position": "AFTER"}),
         {"instances": 1500, "tasks_needed": 1500, "n": 1500, "pick_sql": TASK_PICK_SQL}),
        ("jump-to-node", "long8",
         lambda row: post(f"/api/v1/tasks/{row[0]}/jump-to-node",
                          {"commandId": f"bl-{row[0]}-{uuid.uuid4().hex[:6]}",
                           "targetNodeDefKey": "n4"}),
         {"instances": 1500, "tasks_needed": 1500, "n": 1500, "pick_sql": TASK_PICK_SQL}),
        ("reject-to-node", "long8",
         lambda row: post(f"/api/v1/tasks/{row[0]}/reject-to-node",
                          {"commandId": f"bl-{row[0]}-{uuid.uuid4().hex[:6]}",
                           "targetNodeDefKey": "n2"}),
         {"instances": 1500, "tasks_needed": 1500, "n": 1500, "pick_sql": TASK_PICK_SQL}),
        ("withdraw", "serial1",
         lambda row: post(f"/api/v1/instances/{row[1]}/withdraw",
                          {"commandId": f"bl-{row[0]}-{uuid.uuid4().hex[:6]}"}),
         {"instances": 1500, "tasks_needed": 1500, "n": 1500, "pick_sql": TASK_PICK_SQL}),
    ]


def run_start_benchmark(instances=1500, concurrency=100):
    """start 接口基线：直接突发创建实例。"""
    reset_db()
    defid = deploy("serial1")
    sampler = ResourceSampler(PID, 5.0)
    with sampler:
        t0 = time.perf_counter()
        with ThreadPoolExecutor(max_workers=concurrency) as ex:
            results = [f.result() for f in [
                ex.submit(lambda: post("/api/v1/instances/start",
                                       {"processDefId": defid, "definitionVersion": 1, "startedBy": 0,
                                        "variables": {"seq": "b" + str(time.time_ns())}}))
                for _ in range(instances)]]
        elapsed = time.perf_counter() - t0
    summary = summarize(results)
    summary.update({"op": "start", "concurrency": concurrency, "elapsed_s": round(elapsed, 1),
                    "tps": round(summary["fired"] / elapsed, 1) if elapsed > 0 else 0,
                    "resources": sampler.summary()})
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    RESULTS["start"] = summary
    drain_backlog(60)
    return summary


def main():
    global PID
    parser = argparse.ArgumentParser(description="flowEngine 基线压测")
    parser.add_argument("--only", default=None, help="逗号分隔的场景名（含 reads/deploy）")
    parser.add_argument("--merge", default=None, help="仅 --only 时合并的已有结果 JSON 路径")
    args = parser.parse_args()
    selected = set(args.only.split(",")) if args.only else None
    if selected and args.merge and os.path.exists(args.merge):
        with open(args.merge, encoding="utf-8") as fp:
            RESULTS.update(json.load(fp))

    preflight = get("/api/v1/cluster/identity")
    if preflight[1] != 200:
        print(f"应用不可达：{BASE_URL}（status={preflight[1]}）", flush=True)
        sys.exit(2)
    PID = int(server_pid() or 0)
    RESULTS["meta"].update({"base": BASE_URL, "pid": PID})
    print("== 基线压测开始，目标:", BASE_URL, "PID:", PID, flush=True)

    # 写接口：每接口独立 reset + 部署对应定义
    if not selected or selected & {"start", "approve", "reject", "transfer", "add-sign",
                                   "jump-to-node", "reject-to-node", "withdraw"}:
        if not selected or "start" in selected:
            try:
                run_start_benchmark()
            except Exception as error:
                print(f"[start] FAILED: {error}", flush=True)
                RESULTS["start"] = {"op": "start", "error": str(error)[:200], "status": "测试无法执行"}
        for label, defkey, op_fn, prep in write_scenarios():
            if selected and label not in selected:
                continue
            try:
                reset_db()
                defid = deploy(defkey)
                bench_write(label, defid, op_fn, prep)
            except Exception as error:
                print(f"[{label}] FAILED: {error}", flush=True)
                RESULTS[label] = {"op": label, "error": str(error)[:200], "status": "测试无法执行"}

    # 读接口（并发 100，15s）
    if not selected or "reads" in selected or any(x.startswith("q-") for x in selected):
        try:
            reset_db()
            defid = deploy("serial1")
            start_instances(defid, 500, concurrency=100)
            wait_tasks(500)
            drain_backlog(60)
            instances = [r[0] for r in dbq("SELECT id FROM process_instance ORDER BY id LIMIT 100")]
            read_specs = [
                ("q-status", lambda i: f"/api/v1/instances/{i}/status"),
                ("q-detail", lambda i: f"/api/v1/instances/{i}"),
                ("q-current-nodes", lambda i: f"/api/v1/instances/{i}/current-nodes"),
                ("q-variables", lambda i: f"/api/v1/instances/{i}/variables"),
                ("q-records", lambda i: f"/api/v1/instances/{i}/records"),
                ("q-tasks", lambda i: f"/api/v1/instances/{i}/tasks"),
                ("q-pending-feed", lambda i: "/api/v1/tasks/pending-feed?sinceId=0&limit=5000"),
                ("q-tasks-by-assignee", lambda i: "/api/v1/tasks?assigneeId=0&status=0"),
                ("q-def-instances", lambda i: f"/api/v1/definitions/{defid}/instances"),
            ]
            for label, path_fn in read_specs:
                if selected and label not in selected and "reads" not in selected:
                    continue
                bench_read(label, path_fn, instances, 100, 15)
        except Exception as error:
            print("read FAILED:", error, flush=True)

    # 定义 deploy 基线（顺序 200 次，每次唯一 key）
    if not selected or "deploy" in selected:
        try:
            res = []
            started = time.perf_counter()
            for _ in range(200):
                res.append(post("/api/v1/definitions/deploy", {
                    "keyName": f"bl-{uuid.uuid4().hex[:8]}", "name": "bl",
                    "definitionJson": json.dumps(dict(DEFS["serial1"], processDefId=1, version=1,
                                                      startNodeKey="start"))}))
            total_t = max(1e-9, time.perf_counter() - started)
            summary = summarize(res)
            summary.update({"op": "definitions-deploy", "concurrency": 1,
                            "elapsed_s": round(total_t, 1), "tps": round(len(res) / total_t, 1)})
            RESULTS["definitions-deploy"] = summary
            print(json.dumps(summary, ensure_ascii=False), flush=True)
        except Exception as error:
            print("deploy FAILED:", error, flush=True)

    save_result("baseline", RESULTS)
    print("== 基线压测完成", flush=True)


if __name__ == "__main__":
    main()
