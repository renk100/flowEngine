#!/usr/bin/env python3
"""读接口基线：9 个查询端点 × 100 并发 × 15s。"""
import json, uuid, sys, os, time, threading
sys.path.insert(0, os.path.dirname(__file__))
from wf_perf_lib import (post, get, dbq, reset_db, deploy, start_instances, wait_tasks,
                         summarize, save_result, ResourceSampler, server_pid, drain_backlog, DEFS)
PID = int(server_pid(8090))
RESULTS = {"meta": {"base": "http://127.0.0.1:8090", "pid": PID, "date": time.strftime("%Y-%m-%d %H:%M:%S")}}
def bench_read(label, path_fn, C, duration=15):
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
    s.update({"op": label, "concurrency": C, "duration_s": duration, "tps": round(s["fired"] / duration, 1),
              "resources": sampler.summary()})
    print(json.dumps(s, ensure_ascii=False), flush=True)
    RESULTS[label] = s
print("== 读接口基线", flush=True)
reset_db(); defid = deploy("serial1")
start_instances(defid, 500, concurrency=100); wait_tasks(500); drain_backlog(60)
insts = [r[0] for r in dbq("SELECT id FROM process_instance ORDER BY id LIMIT 100")]
print(f"预备 {len(insts)} 实例", flush=True)
for label, fn in [("q-status", lambda i: f"/api/v1/instances/{i}/status"),
                  ("q-detail", lambda i: f"/api/v1/instances/{i}"),
                  ("q-current-nodes", lambda i: f"/api/v1/instances/{i}/current-nodes"),
                  ("q-variables", lambda i: f"/api/v1/instances/{i}/variables"),
                  ("q-records", lambda i: f"/api/v1/instances/{i}/records"),
                  ("q-tasks", lambda i: f"/api/v1/instances/{i}/tasks"),
                  ("q-pending-feed", lambda i: "/api/v1/tasks/pending-feed?sinceId=0&limit=5000"),
                  ("q-tasks-by-assignee", lambda i: "/api/v1/tasks?assigneeId=0&status=0"),
                  ("q-def-instances", lambda i: f"/api/v1/definitions/{defid}/instances")]:
    try:
        bench_read(label, fn, 100, 15)
    except Exception as e:
        print(f"[{label}] FAILED: {e}", flush=True)
        RESULTS[label] = {"op": label, "error": str(e)[:200], "status": "测试无法执行"}
save_result("reads", RESULTS)
print("== 读基线完成", flush=True)
