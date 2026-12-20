"""任务/动作级可逆撤回用例（R 组）。"""

from __future__ import annotations

from ..client import WorkflowAssertionError, WorkflowClient
from ..definitions import (
    DefinitionCache,
    countersign_def,
    recall_cross_node_countersign_def,
    recall_join_def,
)
from ..registry import case


@case(id="R-01", group="R", title="同节点未流转时任务撤回仅影响本人", tags=["recall"])
def case_same_node_recall(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("basic-cs2", "双人会签", lambda: countersign_def([88, 100]))
    inst_id = client.start_instance(d["id"], d["version"])
    tasks = client.await_pending_tasks(inst_id, node_key="cs1", min_count=2)
    t88 = next(t for t in tasks if int(t["assigneeId"]) == 88)
    client.approve(t88["id"], operator_id=88, opinion="先通过")
    client.recall(t88["id"], operator_id=88, reason="同节点撤回")
    pending = client.await_pending_tasks(inst_id, node_key="cs1", min_count=2)
    assignees = {int(t["assigneeId"]) for t in pending}
    if assignees != {88, 100}:
        raise WorkflowAssertionError(f"同节点撤回后待办处理人异常：{assignees}")


@case(id="R-02", group="R", title="跨节点撤回策略 SELF_ONLY vs ALL_NODE_TASKS", tags=["recall", "composite"])
def case_cross_node_recall_strategies(client: WorkflowClient, defs: DefinitionCache) -> None:
    # SELF_ONLY：仅恢复操作撤回人自己的任务
    d_self = defs.ensure(
        "recall-self-only",
        "跨节点撤回 SELF_ONLY",
        lambda: recall_cross_node_countersign_def("SELF_ONLY"),
    )
    inst1 = client.start_instance(d_self["id"], d_self["version"])
    t1 = client.await_pending_tasks(inst1, node_key="ap1", min_count=2)
    t88 = next(t for t in t1 if int(t["assigneeId"]) == 88)
    t100 = next(t for t in t1 if int(t["assigneeId"]) == 100)
    client.approve(t88["id"], operator_id=88)
    client.approve(t100["id"], operator_id=100)
    client.await_pending_tasks(inst1, node_key="ap2", min_count=1)
    client.recall(t100["id"], operator_id=100, reason="仅撤自己")
    restored1 = client.await_pending_tasks(inst1, node_key="ap1", min_count=1)
    if len(restored1) != 1 or int(restored1[0]["assigneeId"]) != 100:
        raise WorkflowAssertionError(f"SELF_ONLY 应仅恢复 100 的任务，实际={restored1}")

    # ALL_NODE_TASKS：恢复节点全部任务
    d_all = defs.ensure(
        "recall-all-tasks",
        "跨节点撤回 ALL_NODE_TASKS",
        lambda: recall_cross_node_countersign_def("ALL_NODE_TASKS"),
    )
    inst2 = client.start_instance(d_all["id"], d_all["version"])
    t2 = client.await_pending_tasks(inst2, node_key="ap1", min_count=2)
    a88 = next(t for t in t2 if int(t["assigneeId"]) == 88)
    a100 = next(t for t in t2 if int(t["assigneeId"]) == 100)
    client.approve(a88["id"], operator_id=88)
    client.approve(a100["id"], operator_id=100)
    client.await_pending_tasks(inst2, node_key="ap2", min_count=1)
    client.recall(a100["id"], operator_id=100, reason="全员撤回")
    restored2 = client.await_pending_tasks(inst2, node_key="ap1", min_count=2)
    if {int(t["assigneeId"]) for t in restored2} != {88, 100}:
        raise WorkflowAssertionError(f"ALL_NODE_TASKS 应恢复 88 和 100，实际={restored2}")


@case(id="R-03", group="R", title="未收敛 Join 到达可撤回，收敛放行后拒绝 WF-3204", tags=["recall", "fork-join"])
def case_unconverged_join_recall(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("recall-join", "未收敛 Join 撤回", recall_join_def)
    inst_id = client.start_instance(d["id"], d["version"])
    b1 = client.await_pending_tasks(inst_id, node_key="b1", min_count=1)[0]
    client.approve(b1["id"], operator_id=88, opinion="先到 Join")
    client.await_until(
        lambda: (client.get_graph_preview(inst_id).get("nodes") or {}).get("jg", {}).get("state") == "WAITING",
        desc="jg 进入 WAITING",
    )
    client.recall(b1["id"], operator_id=88, reason="汇聚前撤回")
    b1_again = client.await_pending_tasks(inst_id, node_key="b1", min_count=1)[0]
    b2 = client.await_pending_tasks(inst_id, node_key="b2", min_count=1)[0]
    client.approve(b1_again["id"], operator_id=88)
    client.approve(b2["id"], operator_id=100)
    client.await_pending_tasks(inst_id, node_key="after", min_count=1)

    denied = client.recall_raw(b1_again["id"], operator_id=88, reason="收敛后禁止撤回")
    client.assert_error_code(denied, "WF-3204", expected_status=409, ctx="汇聚放行后撤回必须拒绝")


@case(id="R-05", group="R", title="终态实例完成后可撤回复活重审", tags=["recall"])
def case_terminal_resurrection(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("recall-join", "未收敛 Join 撤回", recall_join_def)
    inst_id = client.start_instance(d["id"], d["version"])
    b1 = client.await_pending_tasks(inst_id, node_key="b1", min_count=1)[0]
    b2 = client.await_pending_tasks(inst_id, node_key="b2", min_count=1)[0]
    client.approve(b1["id"], operator_id=88)
    client.approve(b2["id"], operator_id=100)
    after = client.await_pending_tasks(inst_id, node_key="after", min_count=1)[0]
    client.approve(after["id"], operator_id=101)
    client.await_status(inst_id, "COMPLETED")

    client.recall(after["id"], operator_id=101, reason="复活重审")
    client.await_status(inst_id, "RUNNING")
    client.await_pending_tasks(inst_id, node_key="after", min_count=1)
