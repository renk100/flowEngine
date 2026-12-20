"""3+ 特性同图复合叠加验收场景（M 组）。"""

from __future__ import annotations

from ..client import WorkflowAssertionError, WorkflowClient
from ..definitions import (
    DefinitionCache,
    install_nested_4way_replica,
    install_parallel_async_subprocess,
    install_return_feel_designation_composite,
)
from ..registry import case


@case(
    id="M-01",
    group="M",
    title="4 路嵌套并行+包容+ANY 多子流程+双层 Join（正逆序）",
    tags=["composite", "fork-join", "subprocess", "graph-preview"],
    description="复刻 409951995227537408：内层先完与外层先完两种到达顺序下 join0 均不提前放行也不滞留。",
)
def case_replica_nested_4way_both_orders(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure_bundle("m01-replica-4way", install_nested_4way_replica)

    # 顺序 1：内层包容 + 子流程 ANY 先完 → join0 仍须 WAITING
    inst1 = client.start_instance(d["id"], d["version"])
    in1 = client.await_pending_tasks(inst1, node_key="in1")[0]
    in2 = client.await_pending_tasks(inst1, node_key="in2")[0]
    client.approve(in1["id"], operator_id=88)
    client.approve(in2["id"], operator_id=100)
    subs1 = client.await_sub_processes(inst1, min_count=3)
    c1 = int(subs1[0]["childInstanceId"])
    client.approve(client.await_pending_tasks(c1, node_key="a1")[0]["id"], operator_id=88)
    client.await_until(
        lambda: (client.get_graph_preview(inst1).get("nodes") or {}).get("join0", {}).get("state") == "WAITING",
        desc="外层未到时 join0 保持 WAITING",
    )
    if client.get_pending_tasks(inst1, node_key="after"):
        raise WorkflowAssertionError("外层未完成时 after 不得提前激活")
    client.approve(client.await_pending_tasks(inst1, node_key="outerA")[0]["id"], operator_id=101)
    client.approve(client.await_pending_tasks(inst1, node_key="outerB")[0]["id"], operator_id=102)
    client.approve(client.await_pending_tasks(inst1, node_key="after")[0]["id"], operator_id=88)
    client.await_status(inst1, "COMPLETED")
    client.assert_terminal_clean(inst1)

    # 顺序 2：外层先完 → 内层 + 子流程收尾后放行
    inst2 = client.start_instance(d["id"], d["version"])
    client.approve(client.await_pending_tasks(inst2, node_key="outerA")[0]["id"], operator_id=101)
    client.approve(client.await_pending_tasks(inst2, node_key="outerB")[0]["id"], operator_id=102)
    subs2 = client.await_sub_processes(inst2, min_count=3)
    c2 = int(subs2[0]["childInstanceId"])
    client.approve(client.await_pending_tasks(c2, node_key="a1")[0]["id"], operator_id=88)
    client.approve(client.await_pending_tasks(inst2, node_key="in1")[0]["id"], operator_id=88)
    client.approve(client.await_pending_tasks(inst2, node_key="in2")[0]["id"], operator_id=100)
    client.approve(client.await_pending_tasks(inst2, node_key="after")[0]["id"], operator_id=88)
    client.await_status(inst2, "COMPLETED")
    client.assert_terminal_clean(inst2)


@case(
    id="M-02",
    group="M",
    title="并行分支+异步子流程+兄弟汇聚+运行图",
    tags=["composite", "fork-join", "subprocess", "async", "graph-preview"],
)
def case_parallel_async_subprocess_graph(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure_bundle("parallel-async-sub", install_parallel_async_subprocess)
    inst_id = client.start_instance(d["id"], d["version"])
    subs = client.await_sub_processes(inst_id, min_count=1)
    child_id = int(subs[0]["childInstanceId"])
    client.assert_graph_node_state(inst_id, "jg", "WAITING")
    client.approve(client.await_pending_tasks(inst_id, node_key="sibling")[0]["id"], operator_id=100)
    after = client.await_pending_tasks(inst_id, node_key="after")[0]
    client.assert_graph_node_state(inst_id, "after", "ACTIVE")
    client.approve(after["id"], operator_id=101)
    client.await_status(inst_id, "COMPLETED")
    client.assert_terminal_clean(inst_id)
    # 异步子流程后置独立完成
    client.approve(client.await_pending_tasks(child_id, node_key="childAp")[0]["id"], operator_id=88)
    client.await_status(child_id, "COMPLETED")
    client.assert_terminal_clean(child_id)


@case(
    id="M-03",
    group="M",
    title="FEEL+动态指派覆盖+跨节点全员撤回+运行图预测",
    tags=["composite", "feel", "designation", "recall", "graph-preview"],
)
def case_feel_designation_recall_composite(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure_bundle("m03-feel-desig-recall", install_return_feel_designation_composite)
    inst_id = client.start_instance(d["id"], d["version"], variables={"amount": 2500, "level": "P7"})
    tasks = client.await_pending_tasks(inst_id, node_key="ap1", min_count=2)
    t88 = next(t for t in tasks if int(t["assigneeId"]) == 88)
    t100 = next(t for t in tasks if int(t["assigneeId"]) == 100)

    client.approve(t88["id"], operator_id=88)
    client.approve(
        t100["id"],
        operator_id=100,
        designations=[{"targetNodeKey": "gw1", "designationType": "GATEWAY_BRANCH", "values": ["lowAp"]}],
    )
    client.await_pending_tasks(inst_id, node_key="lowAp")
    client.assert_graph_node_state(inst_id, "lowAp", "ACTIVE")
    client.assert_graph_node_state(inst_id, "highAp", "UNSTARTED")

    client.recall(t100["id"], operator_id=100, reason="ALL_NODE_TASKS 复合撤回")
    restored = client.await_pending_tasks(inst_id, node_key="ap1", min_count=2)
    if {int(t["assigneeId"]) for t in restored} != {88, 100}:
        raise WorkflowAssertionError(f"ALL_NODE_TASKS 应恢复两位审批人：{restored}")
