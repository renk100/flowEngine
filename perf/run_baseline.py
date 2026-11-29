#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""基线压测：对项目实际暴露的全部 22 个 HTTP 端点逐个测基准吞吐与延迟。

写接口在隔离数据上执行（每接口独立 reset + 预备数据），读接口并发压真实数据。
输出 perf/results/baseline-*.json。
"""
import json, uuid, sys, os, time, threading
sys.path.insert(0, os.path.dirname(__file__))
from wf_perf_lib import (BASE, post, get, dbq, reset_db, deploy, start_instances, wait_tasks,
                         summarize, save_result, ResourceSampler, server_pid, drain_backlog,
                         fire_commands, DEFS)
from concurrent.futures import ThreadPoolExecutor

PID = int(server_pid(8090))
RESULTS = {"meta": {"base": BASE, "pid": PID, "date": time.strftime("%Y-%m-%d %H:%M:%S")}}

def bench_write(label, op_fn, prep, C=100):
    """写接口基线：prep 造数据 → C 并发打 op_fn(task_id, instance_id) → 统计。"""
    reset_db(); defid = deploy(prep["def"]) if prep.get("def") else None
    n = prep.get("n", 1500)
    if defid:
        started = start_instances(defid, prep.get("instances", n), concurrency=100)
        assert wait_tasks(prep.get("tasks_needed", n)), "任务不足"
    prep_args = prep.get("prep_args", {})
    if prep.get("prep_fn"): prep["prep_fn"](defid, n, prep_args)
    tasks = dbq(prep["pick_sql"].format(n=n, defid=defid)) if prep.get("pick_sql") else []
    print(f"[{label}] 备妥 {len(tasks)} 个目标, 开始 {C} 并发...", flush=True)
    sampler = ResourceSampler(PID, 5.0)
    with sampler:
        t0 = time.perf_counter()
        with ThreadPoolExecutor(max_workers=C) as ex:
            res = [f.result() for f in [ex.submit(op_fn, t) for t in tasks]]
        elapsed = time.perf_counter() - t0
    s = summarize(res)
    s.update({"op": label, "concurrency": C, "elapsed_s": round(elapsed, 1),
              "tps": round(s["fired"] / elapsed, 1), "resources": sampler.summary()})
    print(json.dumps(s, ensure_ascii=False), flush=True)
    RESULTS[label] = s
    drain_backlog(60)
    return s

def futures_done(futs):
    out = []
    for f in futs:
        try: out.append(f.result())
        except Exception as e: out.append((0, -1, False, "exc:" + type(e).__name__))
    return out

def bench_read(label, path_fn, C, duration=15):
    """读接口基线：先造一条真实实例，再并发 GET。"""
    reset_db(); defid = deploy("serial1")
    start_instances(defid, 10, concurrency=32); wait_tasks(10); drain_backlog(60)
    insts = [r[0] for r in dbq("SELECT id FROM process_instance ORDER BY id LIMIT 500")]
    stop = threading.Event(); results = []
    sampler = ResourceSampler(PID, 5.0)
    def worker():
        i = 0
        while not stop.is_set():
            inst = insts[i % len(insts)]; i += 1
            results.append(get(path_fn(inst)))
    with sampler:
        ths = [threading.Thread(target=worker, daemon=True) for _ in range(C)]
        for th in ths: th.start()
        time.sleep(duration); stop.set()
        for th in ths: th.join(timeout=5)
    s = summarize(results)
    s.update({"op": label, "concurrency": C, "duration_s": duration,
              "tps": round(s["fired"] / duration, 1), "resources": {k: v for k, v in sampler.summary().items()}})
    print(json.dumps(s, ensure_ascii=False), flush=True)
    RESULTS[label] = s
    return s

# ---------------------------------------------------------------- 场景准备

def prep_pick_task(defid, n, args):
    args["defid"] = defid

# 每个写接口的预备与操作定义
SCENARIOS = [
    ("start", "serial1",
     lambda t: post("/api/v1/instances/start",
                    {"processDefId": DEPLOYED["serial1"], "definitionVersion": 1, "startedBy": 0,
                     "variables": {"seq": "b" + str(time.time_ns())}}),
     {"def": "serial1", "instances": 0, "tasks_needed": 0, "n": 1500}),
    ("approve", "serial1",
     lambda t: post(f"/api/v1/tasks/{t[0]}/approve",
                    {"commandId": f"bl-{t[0]}-{uuid.uuid4().hex[:6]}", "opinion": "ok"}),
     {"def": "serial1", "instances": 1500, "tasks_needed": 1500, "n": 1500,
      "pick_sql": "SELECT t.id, t.instance_id FROM task_instance t JOIN process_instance p "
                  "ON p.id=t.instance_id WHERE t.status=0 AND p.status=0 AND p.process_def_id = {defid} ORDER BY t.id LIMIT {n}"}),
    ("reject", "serial1",
     lambda t: post(f"/api/v1/tasks/{t[0]}/reject",
                    {"commandId": f"bl-{t[0]}-{uuid.uuid4().hex[:6]}", "opinion": "no"}),
     {"def": "serial1", "instances": 1500, "tasks_needed": 1500, "n": 1500,
      "pick_sql": "SELECT t.id, t.instance_id FROM task_instance t JOIN process_instance p "
                  "ON p.id=t.instance_id WHERE t.status=0 AND p.status=0 AND p.process_def_id = {defid} ORDER BY t.id LIMIT {n}"}),
    ("transfer", "serial1",
     lambda t: post(f"/api/v1/tasks/{t[0]}/transfer",
                    {"commandId": f"bl-{t[0]}-{uuid.uuid4().hex[:6]}", "targetAssigneeId": 88}),
     {"def": "serial1", "instances": 1500, "tasks_needed": 1500, "n": 1500,
      "pick_sql": "SELECT t.id, t.instance_id FROM task_instance t JOIN process_instance p "
                  "ON p.id=t.instance_id WHERE t.status=0 AND p.status=0 AND p.process_def_id = {defid} ORDER BY t.id LIMIT {n}"}),
    ("add-sign", "serial1",
     lambda t: post(f"/api/v1/instances/{t[1]}/add-sign",
                    {"commandId": f"bl-{t[0]}-{uuid.uuid4().hex[:6]}", "taskId": t[0],
                     "targetAssigneeId": 88, "position": "AFTER"}),
     {"def": "serial1", "instances": 1500, "tasks_needed": 1500, "n": 1500,
      "pick_sql": "SELECT t.id, t.instance_id FROM task_instance t JOIN process_instance p "
                  "ON p.id=t.instance_id WHERE t.status=0 AND p.status=0 AND p.process_def_id = {defid} ORDER BY t.id LIMIT {n}"}),
    ("jump-to-node", "long8",
     lambda t: post(f"/api/v1/tasks/{t[0]}/jump-to-node",
                    {"commandId": f"bl-{t[0]}-{uuid.uuid4().hex[:6]}", "targetNodeDefKey": "n4"}),
     {"def": "long8", "instances": 1500, "tasks_needed": 1500, "n": 1500,
      "pick_sql": "SELECT t.id, t.instance_id FROM task_instance t JOIN process_instance p "
                  "ON p.id=t.instance_id WHERE t.status=0 AND p.status=0 AND p.process_def_id = {defid} ORDER BY t.id LIMIT {n}"}),
    ("reject-to-node", "long8",
     lambda t: post(f"/api/v1/tasks/{t[0]}/reject-to-node",
                    {"commandId": f"bl-{t[0]}-{uuid.uuid4().hex[:6]}", "targetNodeDefKey": "n2"}),
     {"def": "long8", "instances": 1500, "tasks_needed": 1500, "n": 1500,
      "pick_sql": "SELECT t.id, t.instance_id FROM task_instance t JOIN process_instance p "
                  "ON p.id=t.instance_id WHERE t.status=0 AND p.status=0 AND p.process_def_id = {defid} ORDER BY t.id LIMIT {n}"}),
    ("withdraw", "serial1",
     lambda t: post(f"/api/v1/instances/{t[1]}/withdraw",
                    {"commandId": f"bl-{t[0]}-{uuid.uuid4().hex[:6]}"}),
     {"def": "serial1", "instances": 1500, "tasks_needed": 1500, "n": 1500,
      "pick_sql": "SELECT t.id, t.instance_id FROM task_instance t JOIN process_instance p "
                  "ON p.id=t.instance_id WHERE t.status=0 AND p.status=0 AND p.process_def_id = {defid} ORDER BY t.id LIMIT {n}"}),
]

DEPLOYED = {}


if len(sys.argv) > 1 and sys.argv[1] == "--only":
    only = set(sys.argv[2].split(","))
    SCENARIOS[:] = [s for s in SCENARIOS if s[0] in only]
    RESULTS.update(json.load(open(sys.argv[3])))  # 已有结果

if __name__ == "__main__":
    print("== 基线压测开始，目标:", BASE, "PID:", PID, flush=True)
    # 写接口（每接口独立 reset + 预备数据，100 并发）
    for label, defkey, op, prep in SCENARIOS:
        try:
            DEPLOYED[defkey] = deploy(defkey)
            prep = dict(prep); prep["def"] = defkey
            # start 特例：直接用 op 打
            if label == "start":
                C = 100
                defid = DEPLOYED[defkey]
                sampler = ResourceSampler(PID, 5.0)
                with sampler:
                    t0 = time.perf_counter()
                    with ThreadPoolExecutor(max_workers=C) as ex:
                        res2 = [f.result() for f in [ex.submit(lambda i: post("/api/v1/instances/start",
                                {"processDefId": defid, "definitionVersion": 1, "startedBy": 0,
                                 "variables": {"seq": "b" + str(time.time_ns())}}), i) for i in range(prep["n"])]]
                    elapsed = time.perf_counter() - t0
                s = summarize(res2)
                s.update({"op": "start", "concurrency": C, "elapsed_s": round(elapsed, 1),
                          "tps": round(s["fired"] / elapsed, 1), "resources": sampler.summary()})
                print(json.dumps(s, ensure_ascii=False), flush=True)
                RESULTS["start"] = s
                drain_backlog(60)
                continue
            else:
                bench_write(label, op, prep)
        except Exception as e:
            print(f"[{label}] FAILED: {e}", flush=True)
            RESULTS[label] = {"op": label, "error": str(e)[:200], "status": "测试无法执行"}
    # 读接口（并发 100，15s）
    try:
        reset_db(); defid = deploy("serial1")
        start_instances(defid, 500, concurrency=100); wait_tasks(500); drain_backlog(60)
        RESULTS["_probe_inst"] = [r[0] for r in dbq("SELECT id FROM process_instance ORDER BY id LIMIT 100")]
        insts = RESULTS["_probe_inst"]
        bench_read("q-status", lambda i: f"/api/v1/instances/{i}/status", 100, 15)
        bench_read("q-detail", lambda i: f"/api/v1/instances/{i}", 100, 15)
        bench_read("q-current-nodes", lambda i: f"/api/v1/instances/{i}/current-nodes", 100, 15)
        bench_read("q-variables", lambda i: f"/api/v1/instances/{i}/variables", 100, 15)
        bench_read("q-records", lambda i: f"/api/v1/instances/{i}/records", 100, 15)
        bench_read("q-tasks", lambda i: f"/api/v1/instances/{i}/tasks", 100, 15)
        bench_read("q-pending-feed", lambda i: "/api/v1/tasks/pending-feed?sinceId=0&limit=5000", 100, 15)
        bench_read("q-tasks-by-assignee", lambda i: "/api/v1/tasks?assigneeId=0&status=0", 100, 15)
        bench_read("q-def-instances", lambda i: f"/api/v1/definitions/{defid}/instances", 100, 15)
    except Exception as e:
        print("read FAILED:", e, flush=True)
    # 定义 deploy 基线（每次唯一 key）
    defid = deploy("serial1")
    res = []
    for i in range(200):
        res.append(post("/api/v1/definitions/deploy", {"keyName": f"bl-{uuid.uuid4().hex[:8]}", "name": "bl",
            "definitionJson": json.dumps(dict(DEFS["serial1"], processDefId=1, version=1, startNodeKey="start"))}))
    s = summarize(res); s.update({"op": "definitions-deploy", "tps": round(s["fired"] / max(1e-9, sum(r[0] for r in res) / len(res)) / len(res) * len(res) / max(0.001, sum(r[0] for r in res)) , 1)})
    # 简化：顺序 TPS = n / 总耗时
    total_t = sum(r[0] for r in res); s["tps_seq"] = round(len(res) / total_t, 1)
    RESULTS["definitions-deploy"] = s
    print(json.dumps(s, ensure_ascii=False), flush=True)
    save_result("baseline", RESULTS)
    print("== 基线压测完成", flush=True)
