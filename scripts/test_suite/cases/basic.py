"""基础冒烟用例（U / A / B 组）。"""

from __future__ import annotations

from ..client import WorkflowAssertionError, WorkflowClient
from ..definitions import DefinitionCache, countersign_def, feel_gateway_def, or_sign_def
from ..registry import case


@case(id="U-01", group="U", title="部署与查询流程定义", tags=["smoke"])
def case_deploy_and_get(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("basic-or", "基础或签冒烟", or_sign_def)
    res = client.get_definition(d["id"])
    detail = client.assert_ok(res, "查询刚部署的定义")
    if int(detail["id"]) != d["id"]:
        raise WorkflowAssertionError(f"定义 ID 不一致：{detail}")


@case(id="A-01", group="A", title="三人会签全员通过", tags=["smoke"])
def case_countersign_all_approve(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("basic-cs3", "三人会签", lambda: countersign_def([88, 100, 101]))
    inst_id = client.start_instance(d["id"], d["version"])
    tasks = client.await_pending_tasks(inst_id, node_key="cs1", min_count=3)
    for idx, t in enumerate(tasks):
        client.approve(t["id"], operator_id=int(t["assigneeId"]), opinion=f"会签通过#{idx + 1}")
        if idx < 2:
            st = client.get_status(inst_id)
            if st != "RUNNING":
                raise WorkflowAssertionError(f"会签第 {idx + 1} 票后不应终态，实际={st}")
    client.await_status(inst_id, "COMPLETED")
    client.assert_terminal_clean(inst_id)


@case(id="A-03", group="A", title="或签单票通过并作废其余任务", tags=["smoke"])
def case_or_sign_single_approve(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("basic-or", "基础或签冒烟", or_sign_def)
    inst_id = client.start_instance(d["id"], d["version"])
    tasks = client.await_pending_tasks(inst_id, node_key="orAp", min_count=2)
    client.approve(tasks[0]["id"], operator_id=int(tasks[0]["assigneeId"]), opinion="或签通过")
    client.await_status(inst_id, "COMPLETED")
    client.assert_terminal_clean(inst_id)


@case(id="B-01", group="B", title="排他网关 FEEL 复合条件路由", tags=["smoke", "feel"])
def case_feel_exclusive_gateway(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("feel-gw", "FEEL 排他网关", feel_gateway_def)
    high_inst = client.start_instance(d["id"], d["version"], variables={"amount": 2500, "level": "P7"})
    high_tasks = client.await_pending_tasks(high_inst, node_key="highAp", min_count=1)
    client.approve(high_tasks[0]["id"], operator_id=88)
    client.await_status(high_inst, "COMPLETED")
    client.assert_terminal_clean(high_inst)

    low_inst = client.start_instance(d["id"], d["version"], variables={"amount": 2500, "level": "P5"})
    low_tasks = client.await_pending_tasks(low_inst, node_key="lowAp", min_count=1)
    client.approve(low_tasks[0]["id"], operator_id=100)
    client.await_status(low_inst, "COMPLETED")
    client.assert_terminal_clean(low_inst)
