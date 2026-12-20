"""退回前置节点与动态指派用例（D 组）。"""

from __future__ import annotations

from ..client import WorkflowAssertionError, WorkflowClient
from ..definitions import DefinitionCache, designation_feel_def, return_policy_def
from ..registry import case


@case(id="D-01", group="D", title="退回直达 DIRECT_RETURN 跳过中间节点", tags=["return"])
def case_direct_return(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("return-policy", "退回策略模板", return_policy_def)
    inst_id = client.start_instance(d["id"], d["version"])
    client.approve(client.await_pending_tasks(inst_id, node_key="apA")[0]["id"], operator_id=88)
    client.approve(client.await_pending_tasks(inst_id, node_key="apB")[0]["id"], operator_id=100)
    ap_c = client.await_pending_tasks(inst_id, node_key="apC")[0]
    client.reject_to_node(ap_c["id"], "apA", return_mode="DIRECT_RETURN", operator_id=101, opinion="退回直达")
    ap_a2 = client.await_pending_tasks(inst_id, node_key="apA")[0]
    client.approve(ap_a2["id"], operator_id=88, opinion="重审通过")
    client.await_pending_tasks(inst_id, node_key="apC")
    if client.get_pending_tasks(inst_id, node_key="apB"):
        raise WorkflowAssertionError("DIRECT_RETURN 应跳过 apB")


@case(id="D-02", group="D", title="退回顺序 SEQUENTIAL 重走中间节点", tags=["return"])
def case_sequential_return(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("return-policy", "退回策略模板", return_policy_def)
    inst_id = client.start_instance(d["id"], d["version"])
    client.approve(client.await_pending_tasks(inst_id, node_key="apA")[0]["id"], operator_id=88)
    client.approve(client.await_pending_tasks(inst_id, node_key="apB")[0]["id"], operator_id=100)
    ap_c = client.await_pending_tasks(inst_id, node_key="apC")[0]
    client.reject_to_node(ap_c["id"], "apA", return_mode="SEQUENTIAL", operator_id=101, opinion="顺序重走")
    client.approve(client.await_pending_tasks(inst_id, node_key="apA")[0]["id"], operator_id=88)
    client.approve(client.await_pending_tasks(inst_id, node_key="apB")[0]["id"], operator_id=100)
    client.await_pending_tasks(inst_id, node_key="apC")


@case(id="D-03", group="D", title="退回 START 后发起人 RESUBMIT 直达目标节点", tags=["return"])
def case_return_start_resubmit(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("return-policy", "退回策略模板", return_policy_def)
    inst_id = client.start_instance(d["id"], d["version"])
    client.approve(client.await_pending_tasks(inst_id, node_key="apA")[0]["id"], operator_id=88)
    client.approve(client.await_pending_tasks(inst_id, node_key="apB")[0]["id"], operator_id=100)
    ap_c = client.await_pending_tasks(inst_id, node_key="apC")[0]
    client.reject_to_node(ap_c["id"], "start", return_mode="DIRECT_RETURN", operator_id=101)
    start_task = client.await_pending_tasks(inst_id, node_key="start")[0]
    client.resubmit(start_task["id"], operator_id=88, opinion="补正后重提")
    client.await_pending_tasks(inst_id, node_key="apC")


@case(id="D-05", group="D", title="动态指派覆盖 FEEL 网关条件与审批人", tags=["designation", "feel", "graph-preview"])
def case_dynamic_designation_override(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("desig-feel", "动态指派覆盖 FEEL", designation_feel_def)
    inst_id = client.start_instance(d["id"], d["version"], variables={"amount": 5000})
    client.assert_graph_node_state(inst_id, "gw1", "UNSTARTED", expected_route_source="UNKNOWN")

    ap1 = client.await_pending_tasks(inst_id, node_key="ap1")[0]
    client.approve(
        ap1["id"],
        operator_id=88,
        opinion="指派小额分支与两位处理人",
        designations=[
            {"targetNodeKey": "gw1", "designationType": "GATEWAY_BRANCH", "values": ["smallAp"]},
            {"targetNodeKey": "smallAp", "designationType": "ASSIGNEE", "values": ["777", "888"]},
        ],
    )
    small_tasks = client.await_pending_tasks(inst_id, node_key="smallAp", min_count=2)
    assignees = {int(t["assigneeId"]) for t in small_tasks}
    if assignees != {777, 888}:
        raise WorkflowAssertionError(f"指派审批人未生效，期望 {{777, 888}}，实际={assignees}")
    client.assert_graph_node_state(inst_id, "smallAp", "ACTIVE")
    client.assert_graph_node_state(inst_id, "bigAp", "UNSTARTED")
