"""运行图预览、批量审批、精确搜索与 404 契约用例（G 组）。"""

from __future__ import annotations

from ..client import WorkflowAssertionError, WorkflowClient
from ..definitions import DefinitionCache, feel_gateway_def, or_sign_def
from ..registry import case


@case(id="G-01", group="G", title="运行图预览 5 态与 FEEL 条件预测", tags=["graph-preview", "feel", "smoke"])
def case_graph_preview_prediction(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("feel-gw", "FEEL 排他网关", feel_gateway_def)
    inst_id = client.start_instance(d["id"], d["version"], variables={"amount": 3000, "level": "P8"})
    preview = client.get_graph_preview(inst_id)
    nodes = preview.get("nodes") or {}
    if nodes.get("highAp", {}).get("state") != "ACTIVE":
        raise WorkflowAssertionError(f"命中节点应为 ACTIVE：{nodes.get('highAp')}")
    if nodes.get("lowAp", {}).get("state") != "UNSTARTED":
        raise WorkflowAssertionError(f"未命中节点应为 UNSTARTED：{nodes.get('lowAp')}")


@case(id="G-02", group="G", title="批量同意或签冲突显式返回 WF-3203", tags=["batch"])
def case_batch_approve_or_sign_conflict(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("basic-or", "基础或签冒烟", or_sign_def)
    inst_id = client.start_instance(d["id"], d["version"])
    tasks = client.await_pending_tasks(inst_id, node_key="orAp", min_count=2)
    data = client.batch_approve([tasks[0]["id"], tasks[1]["id"]], operator_id=88, opinion="批量冲突测试")
    if int(data.get("succeeded", 0)) != 1 or int(data.get("failed", 0)) != 1:
        raise WorkflowAssertionError(f"期望 1 成功 1 失败，实际={data}")
    results = data.get("results") or []
    if not any(r.get("errorCode") == "WF-3203" for r in results):
        raise WorkflowAssertionError(f"或签冲突必须明确返回 WF-3203：{results}")


@case(id="G-03", group="G", title="按 taskId 精确搜索任务", tags=["smoke"])
def case_search_task_by_id(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("basic-or", "基础或签冒烟", or_sign_def)
    inst_id = client.start_instance(d["id"], d["version"])
    task = client.await_pending_tasks(inst_id, node_key="orAp", min_count=1)[0]
    found = client.search_tasks(task_id=int(task["id"]))
    if len(found) != 1 or int(found[0]["id"]) != int(task["id"]):
        raise WorkflowAssertionError(f"taskId 精确搜索结果异常：{found}")


@case(id="G-04", group="G", title="不存在实例返回友好 404 / WF-1404", tags=["smoke", "graph-preview"])
def case_friendly_404(client: WorkflowClient, _defs: DefinitionCache) -> None:
    res = client.get_graph_preview_raw(999999999)
    client.assert_error_code(res, "WF-1404", expected_status=404, ctx="不存在实例应返回 404 / WF-1404")
