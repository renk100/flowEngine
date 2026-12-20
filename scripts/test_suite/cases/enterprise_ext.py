"""企业级演进用例（Z 组）：多租户预留槽 + 单跳委托端到端验收。"""

from __future__ import annotations

import os

from ..client import WorkflowAssertionError, WorkflowClient
from ..definitions import DefinitionCache, or_sign_def
from ..registry import case

_MULTI_TENANT_ENABLED = os.environ.get("WORKFLOW_TEST_MULTI_TENANT", "").lower() in ("1", "true", "yes")


@case(
    id="Z-01",
    group="Z",
    title="多租户 X-Tenant-Id 读写与任务边界隔离",
    tags=["enterprise"],
    skip_reason=None if _MULTI_TENANT_ENABLED else "未启用 WORKFLOW_TEST_MULTI_TENANT=true（待租户隔离批次上线后启用）",
)
def case_multi_tenant_isolation(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("tenant-or", "租户隔离模板", or_sign_def)
    inst_id = client.start_instance(d["id"], d["version"])
    client.await_pending_tasks(inst_id, node_key="orAp")


@case(
    id="Z-02",
    group="Z",
    title="单跳委托（双方均可/独占）代办、审计记录与双撤回",
    tags=["enterprise", "recall", "composite"],
)
def case_delegation_end_to_end(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("basic-or-delegation", "委托测试或签", lambda: or_sign_def([100]))
    rule = client.create_delegation(100, 200, process_def_id=d["id"], principal_can_act=False)
    rule_id = int(rule["id"])
    try:
        inst_id = client.start_instance(d["id"], d["version"])
        task = client.await_pending_tasks(inst_id, node_key="orAp")[0]
        task_id = int(task["id"])

        # 独占委托期间，代理人可见带 delegated 标记的待办
        delegated = client.search_tasks(assignee_id=200, status=0, include_delegated=True)
        if not any(int(t["id"]) == task_id and t.get("delegated") for t in delegated):
            raise WorkflowAssertionError(f"代理人未查到带 delegated 标记的任务：{delegated}")

        # 原审批人尝试自办被独占拦截（403 WF-3403）
        blocked = client.request(
            "POST",
            f"/api/v1/tasks/{task_id}/approve",
            {"commandId": client.new_command_id("del-block"), "opinion": "独占应拦截"},
            operator_id=100,
        )
        client.assert_error_code(blocked, "WF-3403", expected_status=403, ctx="独占委托应拦截原审批人")

        # 代理人代办通过后，审计记录包含 delegatorId 与 delegationRuleId
        client.approve(task_id, operator_id=200, opinion="代理人同意")
        recs = client.await_until(
            lambda: client.list_delegation_records(delegation_rule_id=rule_id),
            desc="代理操作记录落库",
        )
        if not any(int(r["operatorId"]) == 200 and int(r["delegatorId"]) == 100 for r in recs):
            raise WorkflowAssertionError(f"代理操作审计记录异常：{recs}")

        # 原审批人可撤回代理人操作（A2）
        client.recall(task_id, operator_id=100, reason="原审批人撤回代理操作")
        client.await_pending_tasks(inst_id, node_key="orAp")
    finally:
        client.disable_delegation(rule_id)


@case(
    id="Z-03",
    group="Z",
    title="新建委托规则同步在途待办（双发配对防重 + 独占自动转办）",
    tags=["enterprise", "composite"],
)
def case_delegation_inflight_sync(client: WorkflowClient, defs: DefinitionCache) -> None:
    d_both = defs.ensure("delegation-inflight-both", "在途双发同步或签", lambda: or_sign_def([100]))
    d_excl = defs.ensure("delegation-inflight-excl", "在途独占转办或签", lambda: or_sign_def([101]))

    # 1. 双方可办模式：已有在途待办补发配对任务、防重复派发、一方完成后对端自动 VOIDED
    both_inst = client.start_instance(d_both["id"], d_both["version"])
    principal_task = client.await_pending_tasks(both_inst, node_key="orAp")[0]
    p_task_id = int(principal_task["id"])

    both_rule = client.create_delegation(
        100, 200, process_def_id=d_both["id"], principal_can_act=True, include_in_flight_tasks=True
    )
    both_rule_id = int(both_rule["id"])
    second_rule_id = None
    excl_rule_id = None
    try:
        if int(both_rule.get("inFlightSyncedCount", 0)) < 1:
            raise WorkflowAssertionError(f"双方可办在途同步数量异常：{both_rule}")
        pending_pair = client.await_pending_tasks(both_inst, node_key="orAp", min_count=2)
        assignees = {int(t["assigneeId"]) for t in pending_pair}
        if assignees != {100, 200}:
            raise WorkflowAssertionError(f"双发配对任务处理人异常：{pending_pair}")
        delegate_task_id = next(int(t["id"]) for t in pending_pair if int(t["assigneeId"]) == 200)

        # 重复建规则不得对已配对在途任务二次派发
        second_rule = client.create_delegation(
            100, 201, process_def_id=d_both["id"], principal_can_act=True, include_in_flight_tasks=True
        )
        second_rule_id = int(second_rule["id"])
        if int(second_rule.get("inFlightSyncedCount", 0)) != 0:
            raise WorkflowAssertionError(f"已配对任务不应二次派发：{second_rule}")

        client.approve(p_task_id, operator_id=100, opinion="原审批人先处理")
        client.await_status(both_inst, "COMPLETED")
        delegate_after = client.get_task(delegate_task_id)
        if int(delegate_after["status"]) != 4:
            raise WorkflowAssertionError(f"对端任务应自动作废(status=4)：{delegate_after}")

        # 2. 独占模式：已有在途待办自动转办给代理人
        excl_inst = client.start_instance(d_excl["id"], d_excl["version"])
        orig_excl_task = client.await_pending_tasks(excl_inst, node_key="orAp")[0]
        orig_excl_id = int(orig_excl_task["id"])

        excl_rule = client.create_delegation(
            101, 202, process_def_id=d_excl["id"], principal_can_act=False, include_in_flight_tasks=True
        )
        excl_rule_id = int(excl_rule["id"])
        if int(excl_rule.get("inFlightSyncedCount", 0)) < 1:
            raise WorkflowAssertionError(f"独占模式在途自动转办数量异常：{excl_rule}")
        new_excl_tasks = client.await_pending_tasks(excl_inst, node_key="orAp", min_count=1)
        new_excl_task = next((t for t in new_excl_tasks if int(t["assigneeId"]) == 202), None)
        if new_excl_task is None:
            raise WorkflowAssertionError(f"独占自动转办未生成代理人待办：{new_excl_tasks}")
        orig_after = client.get_task(orig_excl_id)
        if int(orig_after["status"]) != 3:
            raise WorkflowAssertionError(f"原任务应已转办(status=3)：{orig_after}")

        client.approve(int(new_excl_task["id"]), operator_id=202, opinion="代理人处理转办任务")
        client.await_status(excl_inst, "COMPLETED")
    finally:
        client.disable_delegation(both_rule_id)
        if second_rule_id is not None:
            client.disable_delegation(second_rule_id)
        if excl_rule_id is not None:
            client.disable_delegation(excl_rule_id)
