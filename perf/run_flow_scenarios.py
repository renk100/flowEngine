#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""流程形状场景压测：串行/长链/并行+汇聚/排他网关/包容网关/会签/或签/比例签/子流程。

每个场景：部署 → 批量启动 → 驱动到完成（DB 待办认领）→ 端到端 TPS + DB 一致性对账。
"""
import argparse
import json
import os
import queue
import sys
import threading
import time
import uuid
sys.path.insert(0, os.path.dirname(__file__))
from wf_perf_lib import (BASE_URL, ResourceSampler, dbq, deploy, drain_backlog, get, post,
                         reset_db, save_result, server_pid, start_instances, wait_tasks)

PID = int(server_pid() or 0)
RESULTS = {"meta": {"base": BASE_URL, "pid": PID, "date": time.strftime("%Y-%m-%d %H:%M:%S")}}


def drive_to_completion(instances, workers=120, timeout=600):
    """驱动流程直到全部根实例完成：DB 查询待办 → 共享队列分发 → approve。

    返回 (approves_fired, elapsed, ok_count)。
    """
    stop = threading.Event()
    work = queue.Queue(maxsize=20000)
    claimed = set()
    claim_lock = threading.Lock()
    results = []
    t0 = time.perf_counter()
    deadline = t0 + timeout

    def done_watcher():
        while not stop.is_set():
            try:
                done = dbq("SELECT COUNT(*) FROM process_instance "
                           "WHERE status=1 AND sub_process_depth=0")[0][0]
                if done >= instances:
                    stop.set()
                    return
            except Exception:
                pass
            time.sleep(2.0)

    def dispatcher():
        # 每轮从 DB 拉一批当前待办；已认领任务若因假阴性未完成，由调度环在后续轮次重新出现时补发
        while not stop.is_set() and time.perf_counter() < deadline:
            try:
                batch = dbq("SELECT t.id FROM task_instance t JOIN process_instance p "
                            "ON p.id=t.instance_id WHERE t.status=0 AND p.status=0 "
                            "ORDER BY t.id LIMIT 500")
            except Exception:
                time.sleep(0.5)
                continue
            for (tid,) in batch:
                with claim_lock:
                    if tid in claimed:
                        continue
                    claimed.add(tid)
                try:
                    work.put_nowait(tid)
                except queue.Full:
                    with claim_lock:
                        claimed.discard(tid)
                    break
            time.sleep(0.05 if batch else 0.2)

    def worker():
        while not stop.is_set() or not work.empty():
            try:
                tid = work.get(timeout=0.5)
            except queue.Empty:
                continue
            results.append(post(f"/api/v1/tasks/{tid}/approve",
                                {"commandId": f"fc-{tid}-{uuid.uuid4().hex[:6]}", "opinion": "ok"}))

    threads = [threading.Thread(target=done_watcher, daemon=True),
               threading.Thread(target=dispatcher, daemon=True)]
    threads += [threading.Thread(target=worker, daemon=True) for _ in range(workers)]
    for thread in threads:
        thread.start()
    while time.perf_counter() < deadline:
        time.sleep(2)
        try:
            done = dbq("SELECT COUNT(*) FROM process_instance "
                       "WHERE status=1 AND sub_process_depth=0")[0][0]
        except Exception:
            done = 0
        if done >= instances:
            break
    stop.set()
    time.sleep(1)
    for thread in threads:
        thread.join(timeout=5)
    elapsed = time.perf_counter() - t0
    ok = sum(1 for r in results if r[1] == 200 and r[2] is True)
    return len(results), elapsed, ok


def scenario(name, defkeys, instances=500):
    """运行一个流程形状场景：部署全部定义 → start → 驱动到完成 → 一致性对账。"""
    print(f"== 场景 {name}: {defkeys}, {instances} 实例", flush=True)
    reset_db()
    # 子流程父定义通过固定 key `child_flow` 引用子定义
    defids = {key: deploy(key, keyName="child_flow" if key == "subprocess_child" else None)
              for key in defkeys}
    sampler = ResourceSampler(PID, 5.0)
    with sampler:
        t0 = time.perf_counter()
        main_def = defids[defkeys[0]]
        started = start_instances(main_def, instances, concurrency=100)
        # 等待实例行落库后再驱动，避免并发启动窗口内实例未持久化导致假阴性
        for _ in range(60):
            if dbq("SELECT COUNT(*) FROM process_instance")[0][0] >= started:
                break
            time.sleep(0.5)
        wait_tasks(1, timeout=30)
        fired, elapsed, ok = drive_to_completion(instances, timeout=max(300, instances // 2))
        total_elapsed = time.perf_counter() - t0
    drain_backlog(120)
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
    summary = {
        "op": name, "defs": defkeys, "instances_started": started, "instances_total": inst_total,
        "approves_fired": fired, "approves_ok": ok,
        "approve_tps": round(fired / elapsed, 1) if elapsed > 0 else 0,
        "e2e_instances_tps": round(instances / total_elapsed, 1) if total_elapsed > 0 else 0,
        "e2e_elapsed_s": round(total_elapsed, 1),
        "consistency": {
            "instances_completed": inst_completed, "instances_expected": inst_total,
            "tasks_total": tasks_total, "tasks_approved": tasks_approved,
            "tasks_pending": tasks_pending, "nodes_terminal": nodes_terminal,
            "nodes_pending": nodes_pending, "dead_letter": dead, "wal_backlog": backlog,
            "audits": audits,
            "consistent": inst_completed == inst_total and dead == 0 and backlog == 0,
        },
        "resources": sampler.summary(),
    }
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    RESULTS[name] = summary
    return summary


def main():
    parser = argparse.ArgumentParser(description="flowEngine 流程形状场景端到端压测")
    parser.add_argument("scenarios", nargs="?", default=None,
                        help="逗号分隔场景名（serial,long8,parallel3,exclusive,inclusive,countersign3,orsign3,percentage4,subprocess）")
    args = parser.parse_args()
    preflight = get("/api/v1/cluster/identity")
    if preflight[1] != 200:
        print(f"应用不可达：{BASE_URL}（status={preflight[1]}）", flush=True)
        sys.exit(2)
    only = args.scenarios.split(",") if args.scenarios else None
    scenes = [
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
    for name, keys, count in scenes:
        if only and name not in only:
            continue
        try:
            # 等上一场景异步落库排空再 reset，避免 TRUNCATE 与落库竞争
            drain_backlog(120)
            time.sleep(2)
            import wf_perf_lib
            wf_perf_lib._local.conn = None
            scenario(name, keys, count)
        except Exception as error:
            import traceback
            traceback.print_exc()
            RESULTS[name] = {"op": name, "error": str(error)[:300], "status": "测试无法执行"}
    save_result("flow-scenarios", RESULTS)
    print("== 流程形状场景完成", flush=True)


if __name__ == "__main__":
    main()
