#!/usr/bin/env python3
"""全接口压测脚本：覆盖 flowEngine 全部 HTTP 端点（单节点环境）。

用法：
  python3 scripts/full_api_stress_test.py
  python3 scripts/full_api_stress_test.py --base http://127.0.0.1:8080 --def-id <processDefId> --def-version 1

设计：
  Phase 1 写接口：每个迭代独立"造数"（启动新实例 + 取任务），只对目标写接口计时，
          并发压测并统计成功/失败与延迟分位。
  Phase 2 读接口：固定实例/任务池，并发压测，覆盖实例/任务/定义/集群/管理各查询端点。
  Phase 3 管理接口：部署临时定义 → 删除；pending-feed 清空；激活意图查询/重试（无 FAILED 则跳过）。
  Phase 4 混合读写：读为主 + 少量写，测稳态吞吐与错误率。
  Phase 5 功能断言：nodeName、includeSubProcess 聚合、子流程关系 mode、pending-feed 响应形状。

输出：控制台汇总表 + perf/results/full-api-stress-<ts>.json
"""
import argparse
import json
import os
import random
import statistics
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

from test_definitions import (
    default_headers,
    deploy_functional_scenario,
    resolve_base_url,
    resolve_operator_id,
    resolve_tenant_id,
)

STARTER = 88
APPROVER = 77

TEMP_DEF = json.dumps({
    "processDefId": 0, "version": 1, "startNodeKey": "start", "transitionMode": "SYNC",
    "nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [0],
         "edges": [{"target": "end"}]},
        {"key": "end", "type": "END", "edges": []},
    ]
})


class EndpointStat:
    def __init__(self, name):
        self.name = name
        self.lat = []
        self.ok = 0
        self.err = 0
        self.errors = []
        self.lock = threading.Lock()

    def record(self, ms, ok, detail=""):
        with self.lock:
            self.lat.append(ms)
            if ok:
                self.ok += 1
            else:
                self.err += 1
                if len(self.errors) < 5:
                    self.errors.append(detail)

    def summary(self):
        with self.lock:
            lat = sorted(self.lat)
            n = len(lat)
            def pct(p):
                if not lat:
                    return 0.0
                idx = min(n - 1, max(0, int(round(p / 100.0 * n)) - 1))
                return round(lat[idx], 1)
            return {
                "endpoint": self.name,
                "calls": n,
                "ok": self.ok,
                "err": self.err,
                "errRate": round(self.err / n * 100, 2) if n else 0.0,
                "p50": pct(50), "p95": pct(95), "p99": pct(99),
                "max": round(lat[-1], 1) if lat else 0.0,
                "mean": round(statistics.fmean(lat), 1) if lat else 0.0,
                "errors": self.errors,
            }


class Runner:
    def __init__(self, base, def_id, def_version, tenant_id=None, operator_id=None):
        self.base = base.rstrip("/")
        self.def_id = def_id
        self.def_version = def_version
        self.tenant_id = resolve_tenant_id(tenant_id)
        self.operator_id = resolve_operator_id(operator_id)
        self.stats = {}
        self.checks = []
        self.pool_instances = []
        self.pool_tasks = []
        self.session = threading.local()
        self.pool_lock = threading.Lock()
        self.stats_lock = threading.Lock()

    # ---------- HTTP ----------
    def http(self):
        if not hasattr(self.session, "s"):
            s = requests.Session()
            s.headers.update({
                "Connection": "keep-alive",
                "X-Tenant-Id": self.tenant_id,
                "X-Operator-Id": self.operator_id,
            })
            self.session.s = s
        return self.session.s

    def call(self, method, path, body=None, timeout=30):
        url = self.base + path
        started = time.perf_counter()
        try:
            if method == "GET":
                resp = self.http().get(url, timeout=timeout)
            elif method == "POST":
                resp = self.http().post(url, json=body, timeout=timeout)
            elif method == "DELETE":
                resp = self.http().delete(url, timeout=timeout)
            else:
                raise ValueError("unsupported method " + method)
            elapsed = (time.perf_counter() - started) * 1000
            try:
                payload = resp.json()
            except ValueError:
                payload = {}
            success = resp.status_code == 200 and payload.get("success") is not False
            detail = ""
            if not success:
                detail = f"http={resp.status_code} code={payload.get('errorCode')} msg={str(payload.get('errorMessage'))[:80]}"
            return elapsed, success, payload, detail
        except Exception as error:  # 连接层失败
            elapsed = (time.perf_counter() - started) * 1000
            return elapsed, False, {}, f"{type(error).__name__}: {error}"

    def stat(self, name):
        with self.stats_lock:
            if name not in self.stats:
                self.stats[name] = EndpointStat(name)
            return self.stats[name]

    def check(self, name, ok, detail=""):
        self.checks.append({"name": name, "ok": bool(ok), "detail": "" if ok else str(detail)[:200]})
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + ("" if ok else f"  {str(detail)[:160]}"))

    # ---------- 造数 ----------
    def start_instance(self, def_id=None, def_version=None):
        body = {
            "processDefId": def_id or self.def_id,
            "definitionVersion": def_version or self.def_version,
            "startedBy": STARTER,
            "variables": {},
            # 唯一 businessKey：每个压测请求代表独立实例，不能被接入层防抖当成重复请求
            "businessKey": "stress-" + uuid.uuid4().hex,
        }
        _, ok, payload, detail = self.call("POST", "/api/v1/instances/start", body)
        if not ok:
            raise RuntimeError("start failed: " + detail)
        return payload["data"]["instanceId"]

    def pending_task(self, instance_id):
        _, ok, payload, _ = self.call("GET", f"/api/v1/instances/{instance_id}/tasks")
        if not ok:
            return None
        tasks = [t for t in payload.get("data", []) if t.get("status") == 0]
        return tasks[0] if tasks else None

    def seed_pool(self, size):
        print(f"[seed] 造数：{size} 个实例（部分推进到子流程/终态，供读接口取样）...")
        for i in range(size):
            iid = self.start_instance()
            self.pool_instances.append(iid)
            task = self.pending_task(iid)
            if task:
                self.pool_tasks.append(task)
            if i % 4 == 0:
                # 推进到子流程：审批 approve 节点 3 个会签任务（触发子流程 + 网关分支）
                self.drive_steps(iid, max_steps=12, approve_limit=4)
            if i % 6 == 0:
                # 完整驱动到终态：产出 records/sub-processes/parent 等可读数据
                self.drive_steps(iid, max_steps=60, approve_limit=200)
        print(f"[seed] 完成：实例 {len(self.pool_instances)}，任务样本 {len(self.pool_tasks)}")

    def drive_steps(self, instance_id, max_steps, approve_limit):
        approved = 0
        for _ in range(max_steps):
            _, ok, detail_payload, _ = self.call("GET", f"/api/v1/instances/{instance_id}")
            if not ok or detail_payload["data"]["status"] != "RUNNING":
                return
            _, ok, tasks_payload, _ = self.call(
                "GET", f"/api/v1/instances/{instance_id}/tasks?includeSubProcess=true")
            if not ok:
                return
            pending = [t for t in tasks_payload.get("data", []) if t.get("status") == 0]
            if not pending:
                time.sleep(0.2)
                continue
            for task in pending:
                if approved >= approve_limit:
                    return
                body = {"commandId": "stress-drive-" + uuid.uuid4().hex,
                        "opinion": "stress", "variables": {"ack": 5}}
                self.call("POST", f"/api/v1/tasks/{task['id']}/approve", body)
                approved += 1
            time.sleep(0.2)

    # ---------- 通用压测执行 ----------
    def run_load(self, name, worker, calls, concurrency):
        stat = self.stat(name)
        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futures = [pool.submit(worker, i) for i in range(calls)]
            for future in as_completed(futures):
                try:
                    future.result()
                except Exception as error:
                    stat.record(0.0, False, f"worker: {type(error).__name__}: {error}")
        wall = time.perf_counter() - started
        summary = stat.summary()
        summary["throughput"] = round(summary["calls"] / wall, 1) if wall > 0 else 0.0
        return summary

    # ---------- Phase 1：写接口 ----------
    def phase_writes(self, calls, concurrency):
        print(f"\n[Phase 1] 写接口压测（每接口 {calls} 次，并发 {concurrency}）")
        results = []

        # start：直接计时（每个实例创建都真实发生，返回的实例进入读接口样本池）
        def worker_start(_):
            ms, ok, payload, detail = self.call(
                "POST", "/api/v1/instances/start",
                {"processDefId": self.def_id, "definitionVersion": self.def_version,
                 "startedBy": STARTER, "variables": {},
                 "businessKey": "stress-load-" + uuid.uuid4().hex})
            self.stat("POST /instances/start").record(ms, ok, detail)
            if ok:
                with self.pool_lock:
                    self.pool_instances.append(payload["data"]["instanceId"])
        results.append(self.run_load("POST /instances/start", worker_start, calls, concurrency))

        def write_worker(endpoint, body_fn):
            def run(_):
                try:
                    iid = self.start_instance()
                    task = self.pending_task(iid)
                    if task is None:
                        self.stat(endpoint).record(0.0, False, "no pending task for fresh instance")
                        return
                    path, body = body_fn(iid, task)
                    ms, ok, _, detail = self.call("POST", path, body)
                    self.stat(endpoint).record(ms, ok, detail)
                except Exception as error:
                    self.stat(endpoint).record(0.0, False, f"{type(error).__name__}: {error}")
            return run

        specs = [
            ("POST /tasks/{id}/approve",
             lambda iid, t: (f"/api/v1/tasks/{t['id']}/approve",
                             {"commandId": "stress-approve-" + uuid.uuid4().hex,
                              "opinion": "stress", "variables": {"ack": 5}})),
            ("POST /tasks/{id}/reject",
             lambda iid, t: (f"/api/v1/tasks/{t['id']}/reject",
                             {"commandId": "stress-reject-" + uuid.uuid4().hex,
                              "opinion": "stress-reject"})),
            ("POST /tasks/{id}/transfer",
             lambda iid, t: (f"/api/v1/tasks/{t['id']}/transfer",
                             {"commandId": "stress-transfer-" + uuid.uuid4().hex,
                              "targetAssigneeId": 888})),
            ("POST /instances/{id}/add-sign",
             lambda iid, t: (f"/api/v1/instances/{iid}/add-sign",
                             {"commandId": "stress-addsign-" + uuid.uuid4().hex,
                              "taskId": t["id"], "nodeId": t["nodeId"],
                              "targetAssigneeId": 999, "position": "AFTER"})),
            ("POST /tasks/{id}/jump-to-node",
             lambda iid, t: (f"/api/v1/tasks/{t['id']}/jump-to-node",
                             {"commandId": "stress-jump-" + uuid.uuid4().hex,
                              "targetNodeDefKey": "approval2794"})),
            ("POST /tasks/{id}/reject-to-node",
             lambda iid, t: (f"/api/v1/tasks/{t['id']}/reject-to-node",
                             {"commandId": "stress-rejnode-" + uuid.uuid4().hex,
                              "targetNodeDefKey": "start"})),
            ("POST /instances/{id}/withdraw",
             lambda iid, t: (f"/api/v1/instances/{iid}/withdraw",
                             {"commandId": "stress-withdraw-" + uuid.uuid4().hex})),
        ]
        for endpoint, body_fn in specs:
            results.append(self.run_load(endpoint, write_worker(endpoint, body_fn),
                                         calls, concurrency))
        return results

    # ---------- Phase 2：读接口 ----------
    def phase_reads(self, calls, concurrency):
        print(f"\n[Phase 2] 读接口压测（每接口 {calls} 次，并发 {concurrency}）")
        instances = list(self.pool_instances)
        tasks = list(self.pool_tasks)

        def pick_iid():
            return random.choice(instances)

        def pick_task():
            return random.choice(tasks) if tasks else {"id": 0, "nodeId": 0, "instanceId": pick_iid()}

        def read_worker(endpoint, path_fn):
            def run(_):
                path = path_fn()
                ms, ok, _, detail = self.call("GET", path)
                self.stat(endpoint).record(ms, ok, detail)
            return run

        specs = [
            ("GET /instances/{id}", lambda: f"/api/v1/instances/{pick_iid()}"),
            ("GET /instances/{id}/status", lambda: f"/api/v1/instances/{pick_iid()}/status"),
            ("GET /instances/{id}/current-nodes", lambda: f"/api/v1/instances/{pick_iid()}/current-nodes"),
            ("GET /instances/{id}/variables", lambda: f"/api/v1/instances/{pick_iid()}/variables"),
            ("GET /instances/{id}/records", lambda: f"/api/v1/instances/{pick_iid()}/records"),
            ("GET /instances/{id}/sub-processes", lambda: f"/api/v1/instances/{pick_iid()}/sub-processes"),
            ("GET /instances/{id}/parent", lambda: f"/api/v1/instances/{pick_iid()}/parent"),
            ("GET /instances/{id}/tasks", lambda: f"/api/v1/instances/{pick_iid()}/tasks"),
            ("GET /instances/{id}/tasks?includeSubProcess=true",
             lambda: f"/api/v1/instances/{pick_iid()}/tasks?includeSubProcess=true"),
            ("GET /definitions/{defId}/instances", lambda: f"/api/v1/definitions/{self.def_id}/instances"),
            ("GET /tasks?assigneeId&status&limit",
             lambda: f"/api/v1/tasks?assigneeId={random.choice([77, 770, 771, 90, 91])}&status=0&limit=20"),
            ("GET /tasks?assigneeId&limit",
             lambda: f"/api/v1/tasks?assigneeId={random.choice([77, 770, 771])}&limit=20"),
            ("GET /tasks?limit", lambda: f"/api/v1/tasks?limit=100"),
            ("GET /tasks?beforeId(翻页)",
             lambda: f"/api/v1/tasks?assigneeId=77&beforeId={random.randint(10**17, 8 * 10**17)}&limit=20"),
            ("GET /tasks/pending-feed", lambda: "/api/v1/tasks/pending-feed?sinceId=0&limit=5000"),
            ("GET /definitions", lambda: "/api/v1/definitions"),
            ("GET /definitions/{id}", lambda: f"/api/v1/definitions/{self.def_id}"),
            ("GET /cluster/identity", lambda: "/api/v1/cluster/identity"),
            ("GET /cluster/shard-owner", lambda: f"/api/v1/cluster/shard-owner?instanceId={pick_iid()}"),
            ("GET /admin/activation-intents", lambda: "/api/v1/admin/activation-intents?status=4"),
        ]
        results = []
        for endpoint, path_fn in specs:
            results.append(self.run_load(endpoint, read_worker(endpoint, path_fn), calls, concurrency))
        return results

    # ---------- Phase 3：管理/生命周期接口 ----------
    def phase_admin(self):
        print("\n[Phase 3] 管理/生命周期接口（低速率）")
        results = []
        # 部署临时定义（20 次，每次唯一 key）→ 删除
        def deploy_worker(_):
            key = "stress-def-" + uuid.uuid4().hex[:12]
            body = {"keyName": key, "name": "stress " + key, "definitionJson": TEMP_DEF}
            ms, ok, payload, detail = self.call("POST", "/api/v1/definitions/deploy", body)
            self.stat("POST /definitions/deploy").record(ms, ok, detail)
            if ok:
                temp_id = payload["data"]["id"]
                ms2, ok2, _, detail2 = self.call("DELETE", f"/api/v1/definitions/{temp_id}")
                self.stat("DELETE /definitions/{id}").record(ms2, ok2, detail2)
        results.append(self.run_load("POST /definitions/deploy", deploy_worker, 20, 4))
        results.append(self.stat("DELETE /definitions/{id}").summary())

        # pending-feed 清空（2 次，管理语义，不参与高频压测；间隔超过 2s 防抖窗口）
        for attempt in range(2):
            ms, ok, _, detail = self.call("DELETE", "/api/v1/tasks/pending-feed")
            self.stat("DELETE /tasks/pending-feed").record(ms, ok, detail)
            if attempt == 0:
                time.sleep(2.1)
        results.append(self.stat("DELETE /tasks/pending-feed").summary())

        # 激活意图重试：无 FAILED 则跳过（返回 200 success=false 属预期）
        _, ok, payload, detail = self.call("GET", "/api/v1/admin/activation-intents?status=4")
        failed = payload.get("data", []) if ok else []
        if failed:
            intent_id = failed[0]["id"]
            ms, ok2, _, detail2 = self.call(
                "POST", f"/api/v1/admin/activation-intents/{intent_id}/retry")
            self.stat("POST /admin/activation-intents/{id}/retry").record(ms, ok2, detail2)
            results.append(self.stat("POST /admin/activation-intents/{id}/retry").summary())
        else:
            print("  [SKIP] POST /admin/activation-intents/{id}/retry（当前无 FAILED 意图，接口已实现待故障场景触发）")
            results.append({"endpoint": "POST /admin/activation-intents/{id}/retry", "calls": 0,
                            "ok": 0, "err": 0, "errRate": 0.0, "p50": 0, "p95": 0, "p99": 0,
                            "max": 0, "mean": 0, "throughput": 0, "errors": ["skipped: no FAILED intent"]})
        return results

    # ---------- Phase 4：混合读写 ----------
    def phase_mixed(self, seconds, concurrency):
        print(f"\n[Phase 4] 混合读写稳态（{seconds}s，并发 {concurrency}）")
        stop_at = time.perf_counter() + seconds
        instances = list(self.pool_instances)
        counter = {"reads": 0, "writes": 0, "errors": 0}
        lock = threading.Lock()
        mixed = EndpointStat("MIXED 读写总吞吐")

        def worker(_):
            while time.perf_counter() < stop_at:
                iid = random.choice(instances)
                roll = random.random()
                if roll < 0.7:
                    path = random.choice([
                        f"/api/v1/instances/{iid}",
                        f"/api/v1/instances/{iid}/tasks",
                        f"/api/v1/instances/{iid}/current-nodes",
                        f"/api/v1/instances/{iid}/records",
                        f"/api/v1/definitions/{self.def_id}/instances",
                        "/api/v1/tasks?limit=50",
                    ])
                    ms, ok, _, detail = self.call("GET", path)
                    with lock:
                        counter["reads"] += 1
                        if not ok:
                            counter["errors"] += 1
                    mixed.record(ms, ok, detail)
                else:
                    try:
                        new_iid = self.start_instance()
                        task = self.pending_task(new_iid)
                        if task:
                            ms, ok, _, detail = self.call(
                                "POST", f"/api/v1/tasks/{task['id']}/approve",
                                {"commandId": "stress-mixed-" + uuid.uuid4().hex, "opinion": "mixed"})
                            with lock:
                                counter["writes"] += 1
                                if not ok:
                                    counter["errors"] += 1
                            mixed.record(ms, ok, detail)
                    except Exception:
                        with lock:
                            counter["errors"] += 1
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            list(pool.map(worker, range(concurrency)))
        summary = mixed.summary()
        summary["reads"] = counter["reads"]
        summary["writes"] = counter["writes"]
        summary["workerErrors"] = counter["errors"]
        summary["throughput"] = round((counter["reads"] + counter["writes"]) / seconds, 1)
        print(f"  混合：读 {counter['reads']}，写 {counter['writes']}，错误 {counter['errors']}，"
              f"吞吐 {summary['throughput']} req/s")
        return summary

    # ---------- Phase 5：功能断言 ----------
    def phase_assertions(self):
        print("\n[Phase 5] 功能断言（压测期间读模型正确性）")
        iid = self.start_instance()
        task = self.pending_task(iid)
        # WAL 异步落库窗口内任务来自内存待办源，节点反解依赖实例/Execution 行；轮询等待最终一致
        deadline = time.time() + 8
        while time.time() < deadline and task and not task.get("nodeDefKey"):
            time.sleep(0.4)
            task = self.pending_task(iid) or task
        self.check("任务视图携带设计图节点名称 nodeName", bool(task and task.get("nodeName")),
                   f"task={task}")
        if task:
            self.check("任务视图携带 nodeDefKey", bool(task.get("nodeDefKey")), str(task))

        # 聚合子流程任务：驱动实例产生独立实例子流程
        self.drive_steps(iid, max_steps=20, approve_limit=4)
        deadline = time.time() + 15
        child_instance = None
        while time.time() < deadline:
            _, ok, payload, _ = self.call("GET", f"/api/v1/instances/{iid}/sub-processes")
            subs = payload.get("data", []) if ok else []
            inst = [s for s in subs if s.get("mode") == "INSTANCE" and s.get("childInstanceId")]
            if inst:
                child_instance = inst[0]["childInstanceId"]
                break
            time.sleep(0.5)
        self.check("子流程关系含 mode=INSTANCE 且可查子实例", bool(child_instance), "no child instance")

        _, ok, payload, _ = self.call("GET", f"/api/v1/instances/{iid}/tasks?includeSubProcess=true")
        agg = payload.get("data", []) if ok else []
        self.check("聚合任务查询包含子实例任务",
                   bool(child_instance) and any(t.get("instanceId") == child_instance for t in agg),
                   f"agg={len(agg)} child={child_instance}")

        _, ok, payload, _ = self.call("GET", "/api/v1/tasks/pending-feed?sinceId=0&limit=100")
        self.check("pending-feed 响应形状 {tasks,size}",
                   ok and "tasks" in payload.get("data", {}) and "size" in payload.get("data", {}),
                   str(payload)[:200])

        _, ok, payload, _ = self.call("GET", f"/api/v1/instances/{iid}/parent")
        self.check("父流程查询接口可用（非子实例返回 data=null）", ok, str(payload)[:120])

        _, ok, payload, _ = self.call("GET", f"/api/v1/cluster/shard-owner?instanceId={iid}")
        self.check("分片归属查询可用", ok and payload.get("data", {}).get("local") is True,
                   str(payload)[:160])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default=None,
                        help="服务地址（默认取 WORKFLOW_BASE_URL，否则 http://127.0.0.1:8080）")
    parser.add_argument("--def-id", type=int, default=0,
                        help="复用的父定义 ID；缺省 0 表示运行时动态部署等价测试定义")
    parser.add_argument("--def-version", type=int, default=1)
    parser.add_argument("--write-calls", type=int, default=60)
    parser.add_argument("--read-calls", type=int, default=600)
    parser.add_argument("--write-concurrency", type=int, default=10)
    parser.add_argument("--read-concurrency", type=int, default=20)
    parser.add_argument("--mixed-seconds", type=int, default=45)
    parser.add_argument("--mixed-concurrency", type=int, default=20)
    parser.add_argument("--seed", type=int, default=16)
    parser.add_argument("--tenant-id", default=None, help="X-Tenant-Id 请求头（默认 default）")
    parser.add_argument("--operator-id", default=None, help="X-Operator-Id 请求头（默认 88）")
    parser.add_argument("--out", default="perf/results")
    args = parser.parse_args()

    base = resolve_base_url(args.base)
    tenant_id = resolve_tenant_id(args.tenant_id)
    operator_id = resolve_operator_id(args.operator_id)
    def_id, def_version = args.def_id, args.def_version
    try:
        probe = requests.get(
            base + "/api/v1/cluster/identity",
            headers=default_headers(tenant_id=tenant_id, operator_id=operator_id, content_type=False),
            timeout=10,
        )
    except requests.RequestException as error:
        print(f"应用不可达：{base}（{error}）")
        sys.exit(2)
    if probe.status_code != 200:
        print(f"应用不可达：{base}（status={probe.status_code}）")
        sys.exit(2)
    if def_id == 0:
        scenario = deploy_functional_scenario(base)
        def_id = scenario["parentDefId"]
        def_version = scenario["parentVersion"]
        print(f"# 已部署测试定义 processDefId={def_id} version={def_version} childKey={scenario['childKey']}")
    runner = Runner(base, def_id, def_version, tenant_id=tenant_id, operator_id=operator_id)

    # 预检
    ms, ok, payload, detail = runner.call("GET", "/api/v1/cluster/identity")
    if not ok:
        print(f"应用不可达：{base}（{detail}）")
        sys.exit(2)
    identity = payload["data"]
    print(f"目标：{base} nodeId={identity['nodeId']} nodeCount={identity['nodeCount']}")
    if identity["nodeCount"] != 1:
        print("警告：非单节点配置，压测期间可能有跨节点容器干扰")

    started = time.strftime("%Y%m%d-%H%M%S")
    report = {"startedAt": started, "base": base, "identity": identity,
              "defId": def_id, "defVersion": def_version}

    runner.seed_pool(args.seed)
    report["writes"] = runner.phase_writes(args.write_calls, args.write_concurrency)
    report["reads"] = runner.phase_reads(args.read_calls, args.read_concurrency)
    report["admin"] = runner.phase_admin()
    report["mixed"] = runner.phase_mixed(args.mixed_seconds, args.mixed_concurrency)
    runner.phase_assertions()
    report["checks"] = runner.checks

    print("\n================ 压测结果汇总 ================")
    header = f"{'endpoint':<52}{'calls':>7}{'ok':>7}{'err':>6}{'err%':>7}{'p50':>8}{'p95':>8}{'p99':>8}{'max':>8}{'tps':>8}"
    print(header)
    print("-" * len(header))
    for group in ("writes", "reads", "admin"):
        for item in report[group]:
            print(f"{item['endpoint']:<52}{item['calls']:>7}{item['ok']:>7}{item['err']:>6}"
                  f"{item['errRate']:>7}{item['p50']:>8}{item['p95']:>8}{item['p99']:>8}"
                  f"{item['max']:>8}{item.get('throughput', 0):>8}")
    mixed = report["mixed"]
    print(f"{mixed['endpoint']:<52}{mixed['calls']:>7}{mixed['ok']:>7}{mixed['err']:>6}"
          f"{mixed['errRate']:>7}{mixed['p50']:>8}{mixed['p95']:>8}{mixed['p99']:>8}"
          f"{mixed['max']:>8}{mixed.get('throughput', 0):>8}")

    passed = sum(1 for c in runner.checks if c["ok"])
    print(f"\n功能断言：{passed}/{len(runner.checks)} 通过")
    failed = [c for c in runner.checks if not c["ok"]]
    if failed:
        print("失败断言：")
        for c in failed:
            print(f"  - {c['name']}: {c['detail']}")

    os.makedirs(args.out, exist_ok=True)
    out_path = os.path.join(args.out, f"full-api-stress-{started}.json")
    with open(out_path, "w", encoding="utf-8") as fp:
        json.dump(report, fp, ensure_ascii=False, indent=2)
    print(f"\n报告已写入：{out_path}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
