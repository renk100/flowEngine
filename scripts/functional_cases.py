#!/usr/bin/env python3
"""用例驱动的功能测试：每个用例都断言"接口调用后的业务结果"是否符合预期。

运行时动态部署等价测试定义（不依赖库中已有业务定义 ID）：
  start → approve[77,770,771]会签 → subprocess3(独立实例子流程,ALL,回写ack)
        → exclusivegateway3697(ack>2→approval5528; ack<=2→approval3329) → approval2794 → end

断言维度：实例状态、当前节点、任务状态/归属人、流转记录、子流程关系、变量回写、幂等与过期命令防护。

用法：
  python3 scripts/functional_cases.py --base http://127.0.0.1:8080
  python3 scripts/functional_cases.py --case uc06        # 只跑某个用例
"""
import argparse
import json
import sys
import time
import uuid

import requests

from test_definitions import (TASK_APPROVED, TASK_PENDING, TASK_REJECTED,
                              TASK_TRANSFERRED, TASK_VOIDED, deploy_functional_scenario,
                              resolve_base_url)


class Functional:
    def __init__(self, base):
        self.base = resolve_base_url(base)
        self.passed = 0
        self.failed = 0
        self.failures = []
        scenario = deploy_functional_scenario(self.base)
        self.def_id = scenario["parentDefId"]
        self.def_version = scenario["parentVersion"]
        print(f"# 已部署测试定义 parentDefId={self.def_id} childKey={scenario['childKey']}")

    # ---------- HTTP ----------
    def call(self, method, path, body=None):
        resp = requests.request(method, self.base + path, json=body, timeout=30)
        try:
            payload = resp.json()
        except ValueError:
            payload = {}
        return resp.status_code, payload

    def get(self, path):
        status, payload = self.call("GET", path)
        if status != 200 or payload.get("success") is False:
            raise RuntimeError(f"GET {path} failed: {status} {payload}")
        return payload.get("data")

    def post(self, path, body):
        status, payload = self.call("POST", path, body)
        return status, payload

    # ---------- 业务读取 ----------
    def start(self):
        payload = {
            "processDefId": self.def_id, "definitionVersion": self.def_version,
            "startedBy": 88, "variables": {},
            # 每次启动携带唯一 businessKey，避免接入层 2s 请求防抖把连续用例误判为重复请求
            "businessKey": "func-" + uuid.uuid4().hex,
        }
        status, resp = self.post("/api/v1/instances/start", payload)
        if status != 200 or not resp.get("success") or not resp.get("data"):
            raise RuntimeError(f"启动实例失败 status={status} resp={str(resp)[:200]}")
        return resp["data"]["instanceId"]

    def detail(self, iid):
        return self.get(f"/api/v1/instances/{iid}")

    def status(self, iid):
        return self.detail(iid)["status"]

    def nodes(self, iid):
        return [n["nodeDefKey"] for n in self.get(f"/api/v1/instances/{iid}/current-nodes")]

    def records(self, iid):
        return [(r["fromNodeDefKey"], r["toNodeDefKey"]) for r in self.get(f"/api/v1/instances/{iid}/records")]

    def vars(self, iid):
        return self.get(f"/api/v1/instances/{iid}/variables")

    def subs(self, iid):
        return self.get(f"/api/v1/instances/{iid}/sub-processes")

    def tasks(self, iid, include_sub=False):
        suffix = "?includeSubProcess=true" if include_sub else ""
        return self.get(f"/api/v1/instances/{iid}/tasks{suffix}")

    def pending(self, iid, include_sub=False):
        return [t for t in self.tasks(iid, include_sub) if t["status"] == TASK_PENDING]

    def task_by_assignee(self, iid, assignee, include_sub=False):
        return [t for t in self.tasks(iid, include_sub) if t["assigneeId"] == assignee]

    # ---------- 业务动作 ----------
    def approve(self, task_id, variables=None, command_id=None):
        body = {"commandId": command_id or str(uuid.uuid4()), "opinion": "func"}
        if variables:
            body["variables"] = variables
        return self.post(f"/api/v1/tasks/{task_id}/approve", body)

    def reject(self, task_id):
        return self.post(f"/api/v1/tasks/{task_id}/reject",
                         {"commandId": str(uuid.uuid4()), "opinion": "func-reject"})

    def resubmit(self, task_id, variables=None, command_id=None):
        body = {"commandId": command_id or str(uuid.uuid4()), "opinion": "func-resubmit"}
        if variables:
            body["variables"] = variables
        return self.post(f"/api/v1/tasks/{task_id}/resubmit", body)

    def transfer(self, task_id, target):
        return self.post(f"/api/v1/tasks/{task_id}/transfer",
                         {"commandId": str(uuid.uuid4()), "targetAssigneeId": target})

    def add_sign(self, iid, task, target, position="AFTER"):
        return self.post(f"/api/v1/instances/{iid}/add-sign",
                         {"commandId": str(uuid.uuid4()), "taskId": task["id"],
                          "nodeId": task["nodeId"], "targetAssigneeId": target, "position": position})

    def jump(self, task_id, target_key):
        return self.post(f"/api/v1/tasks/{task_id}/jump-to-node",
                         {"commandId": str(uuid.uuid4()), "targetNodeDefKey": target_key})

    def reject_to(self, task_id, target_key):
        return self.post(f"/api/v1/tasks/{task_id}/reject-to-node",
                         {"commandId": str(uuid.uuid4()), "targetNodeDefKey": target_key})

    def withdraw(self, iid):
        return self.post(f"/api/v1/instances/{iid}/withdraw", {"commandId": str(uuid.uuid4())})

    def drive(self, iid, ack=5, max_steps=60, include_sub=True):
        """把所有待办（含子流程任务）逐个通过，直到实例终态；返回 (终态, 批准数)。"""
        approved = 0
        for _ in range(max_steps):
            if self.status(iid) != "RUNNING":
                return self.status(iid), approved
            pending = self.pending(iid, include_sub)
            if not pending:
                time.sleep(0.3)
                continue
            for t in pending:
                self.approve(t["id"], variables={"ack": ack})
                approved += 1
            time.sleep(0.2)
        return self.status(iid), approved

    # ---------- 断言 ----------
    def check(self, case, name, actual, expected):
        ok = actual == expected
        self._report(case, name, ok, f"actual={actual!r} expected={expected!r}")

    def check_true(self, case, name, condition, detail=""):
        self._report(case, name, bool(condition), detail)

    def _report(self, case, name, ok, detail=""):
        if ok:
            self.passed += 1
            print(f"  [PASS] {name}")
        else:
            self.failed += 1
            self.failures.append(f"{case}: {name} — {detail}")
            print(f"  [FAIL] {name}  {detail}")

    # =====================================================================
    # 用例
    # =====================================================================
    def uc01_start(self):
        print("\nUC-01 启动实例：初始状态/当前节点/任务/记录")
        iid = self.start()
        d = self.detail(iid)
        self.check("UC-01", "实例状态 RUNNING", d["status"], "RUNNING")
        self.check("UC-01", "当前节点=[approve]", self.nodes(iid), ["approve"])
        # WAL 异步落库窗口内节点反解可能瞬时为空：轮询等待最终一致（产品语义允许 ~1s）
        tasks = self.tasks(iid)
        deadline = time.time() + 8
        while time.time() < deadline and tasks and tasks[0].get("nodeDefKey") is None:
            time.sleep(0.3)
            tasks = self.tasks(iid)
        self.check("UC-01", "任务数=3（会签3人）", len(tasks), 3)
        self.check("UC-01", "归属人集合={77,770,771}", sorted(t["assigneeId"] for t in tasks), [77, 770, 771])
        self.check("UC-01", "任务均在 approve 节点", {t["nodeDefKey"] for t in tasks}, {"approve"})
        self.check("UC-01", "节点名=审批节点1", {t["nodeName"] for t in tasks}, {"审批节点1"})
        self.check("UC-01", "任务均待办", {t["status"] for t in tasks}, {TASK_PENDING})
        self.check("UC-01", "记录 start→approve", self.records(iid), [(None, "start"), ("start", "approve")])
        return iid

    def uc02_countersign_partial(self):
        print("\nUC-02 会签部分通过：节点保持活动，其余任务不受影响")
        iid = self.start()
        t77 = self.task_by_assignee(iid, 77)[0]
        status, resp = self.approve(t77["id"])
        self.check_true("UC-02", "审批接口成功", status == 200 and resp.get("success"), str(resp)[:150])
        tasks = self.tasks(iid)
        self.check("UC-02", "77=APPROVED", self.task_by_assignee(iid, 77)[0]["status"], TASK_APPROVED)
        self.check("UC-02", "770/771 仍待办",
                   [self.task_by_assignee(iid, a)[0]["status"] for a in (770, 771)],
                   [TASK_PENDING, TASK_PENDING])
        self.check("UC-02", "实例仍 RUNNING", self.status(iid), "RUNNING")
        self.check("UC-02", "仍在 approve 节点", self.nodes(iid), ["approve"])
        return iid

    def uc03_subprocess_spawn(self):
        print("\nUC-03 会签全通过 → 派生独立实例子流程（ALL 条件等待）")
        iid = self.start()
        for a in (77, 770, 771):
            self.approve(self.task_by_assignee(iid, a)[0]["id"])
        time.sleep(1.0)
        self.check("UC-03", "父实例仍在 RUNNING（等子流程）", self.status(iid), "RUNNING")
        self.check("UC-03", "父当前节点=[subprocess3]", self.nodes(iid), ["subprocess3"])
        subs = self.subs(iid)
        self.check("UC-03", "子流程关系数=1", len(subs), 1)
        self.check("UC-03", "子流程模式=INSTANCE", subs[0]["mode"], "INSTANCE")
        self.check("UC-03", "完成条件=ALL", subs[0]["completionCondition"], "ALL")
        child = subs[0]["childInstanceId"]
        self.check_true("UC-03", "子实例 ID 非空", bool(child), str(subs[0]))
        time.sleep(0.5)
        self.check("UC-03", "子实例 RUNNING", self.status(child), "RUNNING")
        child_tasks = self.tasks(child)
        self.check("UC-03", "子实例任务数=5（10-14）", len(child_tasks), 5)
        self.check("UC-03", "子任务归属人={10,11,12,13,14}",
                   sorted(t["assigneeId"] for t in child_tasks), [10, 11, 12, 13, 14])
        agg = self.tasks(iid, include_sub=True)
        self.check_true("UC-03", "聚合任务包含子实例任务",
                        any(t["instanceId"] == child for t in agg), f"agg={len(agg)}")
        self.check("UC-03", "父变量尚无 ack（子未完成不回写）", "ack" in self.vars(iid), False)
        return iid, child

    def _spawn_and_complete_child(self, ack):
        iid = self.start()
        for a in (77, 770, 771):
            self.approve(self.task_by_assignee(iid, a)[0]["id"])
        time.sleep(1.0)
        child = self.subs(iid)[0]["childInstanceId"]
        end_status, approved = self.drive(child, ack=ack)
        time.sleep(1.0)
        return iid, child, end_status, approved

    def uc04_ack_gt_2_routes_5528(self):
        print("\nUC-04 子流程完成(ALL)→回写 ack=5→网关路由 ack>2 → approval5528")
        iid, child, end_status, _ = self._spawn_and_complete_child(ack=5)
        self.check("UC-04", "子实例 COMPLETED", end_status, "COMPLETED")
        self.check("UC-04", "父当前节点=[approval5528]", self.nodes(iid), ["approval5528"])
        self.check("UC-04", "父变量 ack=5", self.vars(iid).get("ack"), 5)
        subs = self.subs(iid)
        self.check("UC-04", "关系状态 COMPLETED", subs[0]["status"], "COMPLETED")
        pending = self.pending(iid)
        self.check("UC-04", "待办归属人={80,81}（会签2人）", sorted(t["assigneeId"] for t in pending), [80, 81])
        recs = self.records(iid)
        self.check_true("UC-04", "记录包含 subprocess3→exclusivegateway3697",
                        ("subprocess3", "exclusivegateway3697") in recs, str(recs[-4:]))
        self.check_true("UC-04", "记录包含 exclusivegateway3697→approval5528",
                        ("exclusivegateway3697", "approval5528") in recs, str(recs[-4:]))
        return iid

    def uc05_ack_le_2_routes_3329(self):
        print("\nUC-05 子流程完成→回写 ack=1→网关路由 ack<=2 → approval3329")
        iid, child, end_status, _ = self._spawn_and_complete_child(ack=1)
        self.check("UC-05", "子实例 COMPLETED", end_status, "COMPLETED")
        self.check("UC-05", "父当前节点=[approval3329]", self.nodes(iid), ["approval3329"])
        self.check("UC-05", "父变量 ack=1", self.vars(iid).get("ack"), 1)
        pending = self.pending(iid)
        self.check("UC-05", "待办归属人={90,91}（或签2人）", sorted(t["assigneeId"] for t in pending), [90, 91])
        return iid

    def uc06_orsign_voids_late(self):
        print("\nUC-06 或签语义：任一人通过即完成节点，其余任务作废（VOIDED）")
        iid = self.uc05_ack_le_2_routes_3329()
        t90 = self.task_by_assignee(iid, 90)[0]
        status, resp = self.approve(t90["id"])
        self.check_true("UC-06", "90 审批成功", status == 200 and resp.get("success"), str(resp)[:150])
        time.sleep(0.5)
        self.check("UC-06", "父当前节点=[approval2794]", self.nodes(iid), ["approval2794"])
        t90_after = [t for t in self.tasks(iid) if t["id"] == t90["id"]][0]
        self.check("UC-06", "90=APPROVED", t90_after["status"], TASK_APPROVED)
        t91 = self.task_by_assignee(iid, 91)[0]
        self.check("UC-06", "91=VOIDED（或签迟到作废）", t91["status"], TASK_VOIDED)
        pending = self.pending(iid)
        self.check("UC-06", "待办归属人={100,101}", sorted(t["assigneeId"] for t in pending), [100, 101])
        return iid

    def uc07_countersign_completes_instance(self):
        print("\nUC-07 末节点会签通过 → 实例 COMPLETED、无待办")
        iid = self.uc06_orsign_voids_late()
        for a in (100, 101):
            self.approve(self.task_by_assignee(iid, a)[0]["id"])
        time.sleep(1.0)
        self.check("UC-07", "实例 COMPLETED", self.status(iid), "COMPLETED")
        self.check("UC-07", "无待办任务", len(self.pending(iid)), 0)
        recs = self.records(iid)
        self.check_true("UC-07", "记录末尾 approval2794→end", recs[-1] == ("approval2794", "end"), str(recs[-3:]))
        self.check_true("UC-07", "全部任务终态",
                        all(t["status"] != TASK_PENDING for t in self.tasks(iid)), "")
        return iid

    def uc08_transfer(self):
        print("\nUC-08 转办：源任务 TRANSFERRED，新任务给目标人，节点仍活动")
        iid = self.start()
        t77 = self.task_by_assignee(iid, 77)[0]
        status, resp = self.transfer(t77["id"], 999)
        self.check_true("UC-08", "转办接口成功", status == 200 and resp.get("success"), str(resp)[:150])
        time.sleep(0.3)
        t77_after = self.task_by_assignee(iid, 77)[0]
        self.check("UC-08", "源任务 77=TRANSFERRED", t77_after["status"], TASK_TRANSFERRED)
        new_tasks = self.task_by_assignee(iid, 999)
        self.check("UC-08", "目标人 999 有待办", len(new_tasks), 1)
        self.check("UC-08", "新任务在同一节点 approve", new_tasks[0]["nodeDefKey"], "approve")
        self.check("UC-08", "实例仍 RUNNING", self.status(iid), "RUNNING")
        self.check("UC-08", "节点仍活动（待办 770/771/999）",
                   sorted(t["assigneeId"] for t in self.pending(iid)), [770, 771, 999])
        for a in (770, 771, 999):
            self.approve(self.task_by_assignee(iid, a)[0]["id"])
        time.sleep(1.0)
        self.check("UC-08", "全部通过后进入子流程节点", self.nodes(iid), ["subprocess3"])
        return iid

    def uc09_add_sign_after(self):
        print("\nUC-09 后加签：加签人未完成前节点不得终态")
        iid = self.start()
        t77 = self.task_by_assignee(iid, 77)[0]
        status, resp = self.add_sign(iid, t77, 999, "AFTER")
        self.check_true("UC-09", "加签接口成功", status == 200 and resp.get("success"), str(resp)[:150])
        time.sleep(0.3)
        self.check("UC-09", "加签任务已创建（999）", len(self.task_by_assignee(iid, 999)), 1)
        self.approve(self.task_by_assignee(iid, 77)[0]["id"])
        self.approve(self.task_by_assignee(iid, 770)[0]["id"])
        self.approve(self.task_by_assignee(iid, 771)[0]["id"])
        time.sleep(0.5)
        self.check("UC-09", "原会签全通过但加签未完成 → 仍在 approve",
                   self.nodes(iid), ["approve"])
        self.check("UC-09", "实例仍 RUNNING", self.status(iid), "RUNNING")
        self.approve(self.task_by_assignee(iid, 999)[0]["id"])
        time.sleep(1.0)
        self.check("UC-09", "加签完成 → 节点终态进入子流程", self.nodes(iid), ["subprocess3"])
        return iid

    def uc10_jump_to_node(self):
        print("\nUC-10 跳审：源任务作废、节点 JUMPED、直接激活目标节点")
        iid = self.start()
        t77 = self.task_by_assignee(iid, 77)[0]
        status, resp = self.jump(t77["id"], "approval2794")
        self.check_true("UC-10", "跳审接口成功", status == 200 and resp.get("success"), str(resp)[:150])
        time.sleep(0.5)
        self.check("UC-10", "当前节点=[approval2794]", self.nodes(iid), ["approval2794"])
        self.check("UC-10", "源任务 77=VOIDED", self.task_by_assignee(iid, 77)[0]["status"], TASK_VOIDED)
        self.check("UC-10", "其他任务作废/不再待办", len(self.pending(iid)), 2)
        self.check("UC-10", "新节点待办归属人={100,101}",
                   sorted(t["assigneeId"] for t in self.pending(iid)), [100, 101])
        recs = self.records(iid)
        self.check_true("UC-10", "记录 approve→approval2794", ("approve", "approval2794") in recs, str(recs[-3:]))
        return iid

    def uc11_reject_to_node_start(self):
        print("\nUC-11 退回开始节点：生成发起人待办，重新提交后走 start→approve（新任务）")
        iid = self.start()
        t77 = self.task_by_assignee(iid, 77)[0]
        status, resp = self.reject_to(t77["id"], "start")
        self.check_true("UC-11", "退回接口成功", status == 200 and resp.get("success"), str(resp)[:150])
        time.sleep(0.5)
        old_task = [t for t in self.tasks(iid) if t["id"] == t77["id"]][0]
        self.check("UC-11", "源任务=REJECTED", old_task["status"], TASK_REJECTED)
        nodes = self.nodes(iid)
        pending = self.pending(iid)
        self.check("UC-11", "当前节点=[start]", nodes, ["start"])
        self.check("UC-11", "发起人待办=1 且归属人=88",
                   [(t["assigneeId"], t["nodeDefKey"]) for t in pending], [(88, "start")])
        records = self.records(iid)
        self.check_true("UC-11", "记录包含 approve→start", ("approve", "start") in records, str(records[-4:]))
        # 当前语义：退回 START 后暂停等待重新提交，不自动推进到 approve
        status, resp = self.resubmit(pending[0]["id"])
        self.check_true("UC-11", "重新提交接口成功", status == 200 and resp.get("success"), str(resp)[:150])
        time.sleep(0.5)
        new_pending = self.pending(iid)
        self.check("UC-11", "重提后当前节点=[approve]", self.nodes(iid), ["approve"])
        self.check("UC-11", "新待办=3 且均为 PENDING", len(new_pending), 3)
        self.check("UC-11", "新待办归属人={77,770,771}",
                   sorted(t["assigneeId"] for t in new_pending), [77, 770, 771])
        self.check_true("UC-11", "新任务 ID 与旧任务不同",
                        all(t["id"] != t77["id"] for t in new_pending), "")
        return iid

    def uc12_reject_no_target(self):
        print("\nUC-12 驳回（无退回目标）：任务 REJECTED，节点 REJECTED")
        iid = self.start()
        t77 = self.task_by_assignee(iid, 77)[0]
        status, resp = self.reject(t77["id"])
        self.check_true("UC-12", "驳回接口成功", status == 200 and resp.get("success"), str(resp)[:150])
        time.sleep(0.5)
        self.check("UC-12", "源任务 77=REJECTED", self.task_by_assignee(iid, 77)[0]["status"], TASK_REJECTED)
        nodes = self.nodes(iid)
        inst = self.status(iid)
        pending = self.pending(iid)
        # 预期：驳回后实例不应卡死在 RUNNING+无待办；应为终态（REJECTED/CANCELED）
        self.check_true("UC-12", "实例进入终态（不卡死）", inst != "RUNNING", f"status={inst} nodes={nodes}")
        self.check("UC-12", "无残留待办", len(pending), 0)
        return iid

    def uc13_withdraw(self):
        print("\nUC-13 撤回：实例 CANCELED，任务作废")
        iid = self.start()
        status, resp = self.withdraw(iid)
        self.check_true("UC-13", "撤回接口成功", status == 200 and resp.get("success"), str(resp)[:150])
        time.sleep(0.5)
        self.check("UC-13", "实例 CANCELED", self.status(iid), "CANCELED")
        self.check("UC-13", "无待办", len(self.pending(iid)), 0)
        self.check_true("UC-13", "任务均作废(VOIDED)",
                        all(t["status"] == TASK_VOIDED for t in self.tasks(iid)), str(self.tasks(iid))[:200])
        return iid

    def uc14_subprocess_task_back_to_parent(self):
        print("\nUC-14 子流程任务退回/跳转到主流程节点（需求4）")
        iid = self.start()
        for a in (77, 770, 771):
            self.approve(self.task_by_assignee(iid, a)[0]["id"])
        time.sleep(1.0)
        child = self.subs(iid)[0]["childInstanceId"]
        child_task = self.pending(child)[0]
        # 子任务退回主流程的 approval2794 节点
        status, resp = self.reject_to(child_task["id"], "approval2794")
        time.sleep(1.0)
        self.check_true("UC-14", "子任务退回主流程成功",
                        status == 200 and resp.get("success"), json.dumps(resp, ensure_ascii=False)[:180])
        # 预期：子实例作废/终态、父流程移动到 approval2794 并生成待办 {100,101}
        self.check("UC-14", "父当前节点=[approval2794]", self.nodes(iid), ["approval2794"])
        self.check("UC-14", "父待办归属人={100,101}",
                   sorted(t["assigneeId"] for t in self.pending(iid)), [100, 101])
        self.check_true("UC-14", "子实例非 RUNNING", self.status(child) != "RUNNING", self.status(child))
        return iid

    def uc14b_subprocess_task_jump_to_parent(self):
        print("\nUC-14b 子流程任务跳转到主流程节点（跳审变体）")
        iid = self.start()
        for a in (77, 770, 771):
            self.approve(self.task_by_assignee(iid, a)[0]["id"])
        time.sleep(1.0)
        child = self.subs(iid)[0]["childInstanceId"]
        child_task = self.pending(child)[0]
        status, resp = self.jump(child_task["id"], "approval2794")
        self.check_true("UC-14b", "子任务跳转主流程成功", status == 200 and resp.get("success"),
                        json.dumps(resp, ensure_ascii=False)[:180])
        time.sleep(1.0)
        self.check("UC-14b", "父当前节点=[approval2794]", self.nodes(iid), ["approval2794"])
        self.check("UC-14b", "父待办归属人={100,101}",
                   sorted(t["assigneeId"] for t in self.pending(iid)), [100, 101])
        self.check("UC-14b", "子实例 CANCELED（跳转=作废）", self.status(child), "CANCELED")
        return iid

    def uc15_idempotent_command(self):
        print("\nUC-15 幂等：同一 commandId 重复提交不产生重复效果")
        iid = self.start()
        t77 = self.task_by_assignee(iid, 77)[0]
        cid = "func-idem-" + uuid.uuid4().hex
        s1, r1 = self.approve(t77["id"], command_id=cid)
        # 2s 防抖窗口内的完全重复请求：允许接入层 429/WF-1053 拦截，也允许幂等层直接返回成功缓存
        s2, r2 = self.approve(t77["id"], command_id=cid)
        self.check_true("UC-15", "首次调用成功且重复被防抖/幂等拦截",
                        s1 == 200 and r1.get("success")
                        and (s2 == 429 or r2.get("errorCode") == "WF-1053"
                             or (s2 == 200 and r2.get("success"))),
                        f"{r1} / {r2}")
        # 等待防抖窗口过期后再用同一 commandId 重放：必须命中命令级幂等缓存并返回成功，不产生副作用
        time.sleep(2.2)
        s3, r3 = self.approve(t77["id"], command_id=cid)
        self.check_true("UC-15", "防抖窗口后同一 commandId 幂等返回成功",
                        s3 == 200 and r3.get("success"), f"status={s3} resp={r3}")
        self.check("UC-15", "任务数仍=3（无重复副作用）", len(self.tasks(iid)), 3)
        self.check("UC-15", "77=APPROVED", self.task_by_assignee(iid, 77)[0]["status"], TASK_APPROVED)
        return iid

    def uc16_stale_command_guard(self):
        print("\nUC-16 过期任务命令：节点已流转后提交旧任务 → 明确失败且无副作用")
        iid = self.start()
        t77 = self.task_by_assignee(iid, 77)[0]
        for a in (77, 770, 771):
            self.approve(self.task_by_assignee(iid, a)[0]["id"])
        time.sleep(1.0)
        nodes_before = self.nodes(iid)
        tasks_before = len(self.tasks(iid))
        status, resp = self.approve(t77["id"])  # 旧任务（approve 节点已终态）
        self.check_true("UC-16", "过期命令被拒绝（success=false）",
                        status != 200 or resp.get("success") is False,
                        f"status={status} resp={json.dumps(resp, ensure_ascii=False)[:150]}")
        time.sleep(0.5)
        self.check("UC-16", "当前节点未变化", self.nodes(iid), nodes_before)
        self.check("UC-16", "任务数未增加（无重复 fork/建任务）", len(self.tasks(iid)), tasks_before)
        return iid

    # ---------- 运行器 ----------
    def run(self, only=None):
        cases = [
            ("uc01", self.uc01_start),
            ("uc02", self.uc02_countersign_partial),
            ("uc03", self.uc03_subprocess_spawn),
            ("uc04", self.uc04_ack_gt_2_routes_5528),
            ("uc05", self.uc05_ack_le_2_routes_3329),
            ("uc06", self.uc06_orsign_voids_late),
            ("uc07", self.uc07_countersign_completes_instance),
            ("uc08", self.uc08_transfer),
            ("uc09", self.uc09_add_sign_after),
            ("uc10", self.uc10_jump_to_node),
            ("uc11", self.uc11_reject_to_node_start),
            ("uc12", self.uc12_reject_no_target),
            ("uc13", self.uc13_withdraw),
            ("uc14", self.uc14_subprocess_task_back_to_parent),
            ("uc14b", self.uc14b_subprocess_task_jump_to_parent),
            ("uc15", self.uc15_idempotent_command),
            ("uc16", self.uc16_stale_command_guard),
        ]
        for key, fn in cases:
            if only and key != only:
                continue
            try:
                fn()
            except Exception as error:
                self._report(key, f"{key} 执行异常", False, f"{type(error).__name__}: {error}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default=None,
                        help="服务地址（默认取 WORKFLOW_BASE_URL，否则 http://127.0.0.1:8080）")
    parser.add_argument("--case", default=None)
    args = parser.parse_args()

    base = resolve_base_url(args.base)
    try:
        probe = requests.get(base + "/api/v1/cluster/identity", timeout=10)
    except requests.RequestException as error:
        print(f"应用不可达：{base}（{error}）")
        sys.exit(2)
    if probe.status_code != 200:
        print(f"应用不可达：{base}（status={probe.status_code}）")
        sys.exit(2)
    runner = Functional(base)
    runner.run(args.case)

    print(f"\n================ 功能用例结果：{runner.passed} 通过 / {runner.failed} 失败 ================")
    for failure in runner.failures:
        print("  - " + failure)
    sys.exit(1 if runner.failed else 0)


if __name__ == "__main__":
    main()
