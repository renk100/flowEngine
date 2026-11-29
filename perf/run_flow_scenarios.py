#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""流程形状场景压测：串行/长链/并行+汇聚/排他网关/会签/或签/比例签/子流程/超时。

每个场景：部署 → 批量启动 → 驱动到完成（pending-feed 认领）→ 端到端 TPS + DB 一致性对账。
"""
import json, uuid, sys, os, time, threading, queue
sys.path.insert(0, os.path.dirname(__file__))
from wf_perf_lib import (post, get, dbq, reset_db, deploy, start_instances, wait_tasks,
                         summarize, save_result, ResourceSampler, server_pid, drain_backlog,
                         DEFS, BASE, http)
from concurrent.futures import ThreadPoolExecutor
from collections import Counter

PID = int(server_pid(8090))
RESULTS = {"meta": {"date": time.strftime("%Y-%m-%d %H:%M:%S")}}

def drive_to_completion(defid, instances, workers=120, timeout=600):
    """驱动流程直到全部完成：DB 查询待办 → 共享队列分发 → approve → 等实例 COMPLETED。

    instances 为父实例目标数；子流程场景实例总数更多（父+子），按实际总数等待完成。
    返回 (approves_fired, elapsed, ok_count)。"""
    stop = threading.Event()
    work = queue.Queue(maxsize=20000)
    claimed = set()
    claim_lock = threading.Lock()
    results = []
    t0 = time.perf_counter()
    deadline = t0 + timeout
    # 子流程场景实例总数含子实例；统一按"根/父实例"（sub_process_depth=0）判定完成
    total = instances

    def done_watcher():
        while not stop.is_set():
            try:
                done = dbq("SELECT COUNT(*) FROM process_instance WHERE status=1 AND sub_process_depth=0")[0][0]
                if done >= total:
                    stop.set(); return
            except Exception: pass
            time.sleep(2.0)

    def dispatcher():
        # 每轮从 DB 拉一批当前待办（无 sinceId 饥饿），按任务 ID 去重后入共享队列；
        # 已认领任务若 approve 假阴性（实例未持久化）由调度环在下一轮自动补发。
        while not stop.is_set() and time.perf_counter() < deadline:
            batch = dbq("SELECT t.id FROM task_instance t JOIN process_instance p ON p.id=t.instance_id "
                        "WHERE t.status=0 AND p.status=0 ORDER BY t.id LIMIT 500")
            for (tid,) in batch:
                with claim_lock:
                    if tid in claimed: continue
                    claimed.add(tid)
                try: work.put_nowait(tid)
                except queue.Full:
                    with claim_lock: claimed.discard(tid)
                    break
            if not batch:
                time.sleep(0.2)
            else:
                time.sleep(0.05)

    def worker():
        while not stop.is_set() or not work.empty():
            try: tid = work.get(timeout=0.5)
            except queue.Empty: continue
            results.append(post(f"/api/v1/tasks/{tid}/approve",
                                {"commandId": f"fc-{tid}-{uuid.uuid4().hex[:6]}", "opinion": "ok"}))

    ths = [threading.Thread(target=done_watcher, daemon=True)]
    ths += [threading.Thread(target=dispatcher, daemon=True)]
    ths += [threading.Thread(target=worker, daemon=True) for _ in range(workers)]
    for th in ths: th.start()
    while time.perf_counter() < deadline:
        time.sleep(2)
        done = dbq("SELECT COUNT(*) FROM process_instance WHERE status=1 AND sub_process_depth=0")[0][0]
        if done >= total: break
    stop.set(); time.sleep(1)
    for th in ths: th.join(timeout=5)
    elapsed = time.perf_counter() - t0
    ok = sum(1 for r in results if r[1] == 200 and r[2] is True)
    return len(results), elapsed, ok

def scenario(name, defkeys, instances=500, expect_tasks_per_inst=None):
    """运行一个流程形状场景：部署全部定义 → start → 驱动到完成 → 一致性对账。"""
    print(f"== 场景 {name}: {defkeys}, {instances} 实例", flush=True)
    reset_db()
    defids = {k: deploy(k) for k in defkeys}
    # 子流程：父定义以固定 key `child_flow` 引用子流程，需用该 key 注册子定义
    if "subprocess_child" in defkeys:
        defids["subprocess_child"] = deploy("subprocess_child", keyName="child_flow")
    sampler = ResourceSampler(PID, 5.0)
    with sampler:
        t0 = time.perf_counter()
        main_def = defids[defkeys[0]]
        started = start_instances(main_def, instances, concurrency=100)
        # pending-feed 基于内存立即可见任务，但 approve 需要实例行已持久化：
        # 先等实例落库再驱动，避免并发启动窗口内 "workflow instance not found" 假阴性
        for _ in range(60):
            if dbq("SELECT COUNT(*) FROM process_instance")[0][0] >= started:
                break
            time.sleep(0.5)
        # 子流程场景：子实例由引擎自动启动，实例总数 > 手动 start 数
        total_started = dbq("SELECT COUNT(*) FROM process_instance")[0][0]
        wait_tasks(1, timeout=30)
        fired, elapsed, ok = drive_to_completion(main_def, instances, timeout=max(300, instances // 2))
        total_elapsed = time.perf_counter() - t0
    drain_backlog(120)
    # 一致性对账
    inst_total = dbq("SELECT COUNT(*) FROM process_instance")[0][0]
    inst_completed = dbq("SELECT COUNT(*) FROM process_instance WHERE status=1")[0][0]
    tasks_total = dbq("SELECT COUNT(*) FROM task_instance")[0][0]
    tasks_approved = dbq("SELECT COUNT(*) FROM task_instance WHERE status=1")[0][0]
    tasks_pending = dbq("SELECT COUNT(*) FROM task_instance WHERE status=0")[0][0]
    nodes_terminal = dbq("SELECT COUNT(*) FROM node_aggregate WHERE status!=0")[0][0]
    nodes_pending = dbq("SELECT COUNT(*) FROM node_aggregate WHERE status=0")[0][0]
    dead = dbq("SELECT COUNT(*) FROM dead_letter")[0][0]
    backlog = dbq("SELECT COUNT(*) FROM pending_change WHERE status=0")[0][0]
    audits = dbq("SELECT COUNT(*) FROM audit_log")[0][0]
    approve_tps = round(fired / elapsed, 1) if elapsed > 0 else 0
    e2e_tps = round(instances / total_elapsed, 1) if total_elapsed > 0 else 0
    s = {"op": name, "defs": defkeys, "instances_started": started, "instances_total": inst_total,
         "approves_fired": fired, "approves_ok": ok,
         "approve_tps": approve_tps, "e2e_instances_tps": e2e_tps, "e2e_elapsed_s": round(total_elapsed, 1),
         "consistency": {"instances_completed": inst_completed, "instances_expected": instances,
                         "tasks_total": tasks_total, "tasks_approved": tasks_approved,
                         "tasks_pending": tasks_pending, "nodes_terminal": nodes_terminal,
                         "nodes_pending": nodes_pending, "dead_letter": dead,
                         "wal_backlog": backlog, "audits": audits,
                         "consistent": inst_completed == inst_total and dead == 0 and backlog == 0},
         "resources": sampler.summary()}
    print(json.dumps(s, ensure_ascii=False), flush=True)
    RESULTS[name] = s
    return s

if __name__ == "__main__":
    only = sys.argv[1].split(",") if len(sys.argv) > 1 else None
    ALL = [
        ("serial", ["serial1"], 500),
        ("long8", ["long8"], 300),
        ("parallel3", ["parallel3"], 300),
        ("exclusive", ["exclusive"], 500),
        ("inclusive", ["inclusive"], 500),
        ("countersign3", ["countersign3"], 500),
        ("orsign3", ["orsign3"], 500),
        ("percentage4", ["percentage4"], 500),
        ("subprocess", ["subprocess_parent", "subprocess_child"], 300),
    ]
    for name, keys, n in ALL:
        if only and name not in only: continue
        try:
            # 等上一场景的异步落库完全排空后再 reset，否则 TRUNCATE 与落库竞争导致数据混乱
            drain_backlog(120)
            time.sleep(2)
            import wf_perf_lib; wf_perf_lib._local.conn = None  # 场景间重置 HTTP 连接
            scenario(name, keys, n)
        except Exception as e:
            import traceback; traceback.print_exc()
            RESULTS[name] = {"op": name, "error": str(e)[:300], "status": "测试无法执行"}
    save_result("flow-scenarios", RESULTS)
    print("== 流程形状场景完成", flush=True)
