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


@case(
    id="M-07",
    group="M",
    title="委托（双发）+ 前加签 HANDOFF_TO_ADDER + 转交 + 防链式 WF-3403",
    tags=["composite", "enterprise", "delegation"],
    description="覆盖 C-01：双发委托派发后代理人前加签→加签人转交→受托人驳回回流最终决定→通过收敛；并验证代理转交继承 delegatorId 拦截链式代理。",
)
def case_delegation_addsign_transfer_composite(client: WorkflowClient, defs: DefinitionCache) -> None:
    from ..definitions import countersign_def

    d = defs.ensure("m07-del-addsign-transfer", "委托加签转交会签", lambda: countersign_def([100, 201]))
    rule_ab = client.create_delegation(100, 200, process_def_id=d["id"], principal_can_act=True)
    rule_ab_id = int(rule_ab["id"])
    rule_cf = client.create_delegation(300, 600, process_def_id=d["id"], principal_can_act=True)
    rule_cf_id = int(rule_cf["id"])
    try:
        # 1A：双发委托(100->200) -> 200 前加签(BEFORE+HANDOFF_TO_ADDER)给 400 -> 400 转交给 500 -> 500 驳回回流最终决定给 200 -> 200 最终通过
        inst1 = client.start_instance(d["id"], d["version"])
        tasks1 = client.await_pending_tasks(inst1, node_key="csAp", min_count=3)
        t_200 = next(t for t in tasks1 if int(t["assigneeId"]) == 200)
        t_200_id = int(t_200["id"])

        client.add_sign(
            inst1,
            t_200_id,
            400,
            position="BEFORE",
            strategy="BEFORE",
            reject_policy="HANDOFF_TO_ADDER",
            operator_id=200,
        )
        # 前加签门控未解除前，200 审批原代理任务必须被拒 WF-3203
        blocked = client.request(
            "POST",
            f"/api/v1/tasks/{t_200_id}/approve",
            {"commandId": client.new_command_id("gate-block"), "opinion": "门控期应拦截"},
            operator_id=200,
        )
        client.assert_error_code(blocked, "WF-3203", expected_status=409, ctx="前加签门控应拦截源任务审批")

        t_400 = next(
            t for t in client.await_pending_tasks(inst1, node_key="csAp", min_count=4)
            if int(t["assigneeId"]) == 400
        )
        client.transfer(int(t_400["id"]), 500, operator_id=400)
        t_500 = next(
            t for t in client.await_pending_tasks(inst1, node_key="csAp", min_count=3)
            if int(t["assigneeId"]) == 500
        )
        # 500 驳回不终结节点，而是生成最终决定任务回到加签发起人 200
        client.reject(int(t_500["id"]), operator_id=500, opinion="加签转交人驳回回流")
        final_tasks = client.await_until(
            lambda: [
                t for t in client.get_pending_tasks(inst1, node_key="csAp")
                if int(t["assigneeId"]) == 200 and int(t["id"]) != t_200_id
            ],
            desc="等待生成回流给 200 的加签最终决定任务",
        )
        client.approve(int(final_tasks[0]["id"]), operator_id=200, opinion="最终决定通过")
        client.await_status(inst1, "COMPLETED")
        client.assert_terminal_clean(inst1)

        # 1B：双发委托(100->200) -> 200 转交给 300 -> 100 对端自动作废 -> 链式代理 600 被拒 WF-3403
        inst2 = client.start_instance(d["id"], d["version"])
        tasks2 = client.await_pending_tasks(inst2, node_key="csAp", min_count=3)
        t2_100 = next(t for t in tasks2 if int(t["assigneeId"]) == 100)
        t2_200 = next(t for t in tasks2 if int(t["assigneeId"]) == 200)
        t2_201 = next(t for t in tasks2 if int(t["assigneeId"]) == 201)

        client.transfer(int(t2_200["id"]), 300, operator_id=200)
        t2_300 = client.await_until(
            lambda: next(
                (t for t in client.get_pending_tasks(inst2, node_key="csAp") if int(t["assigneeId"]) == 300),
                None,
            ),
            desc="等待生成转交目标 300 的待办任务",
        )
        # 100 对端任务应已作废
        t2_100_after = client.get_task(int(t2_100["id"]))
        if int(t2_100_after["status"]) != 4:
            raise WorkflowAssertionError(f"代理人转交后原审批人对端任务应作废(status=4)：{t2_100_after}")
        # 链式代理 600 尝试代办被拒 WF-3403
        chained = client.request(
            "POST",
            f"/api/v1/tasks/{int(t2_300['id'])}/approve",
            {"commandId": client.new_command_id("chain-block"), "opinion": "禁止二跳链式"},
            operator_id=600,
        )
        client.assert_error_code(chained, "WF-3403", expected_status=403, ctx="转交后的委托任务必须拦截链式代理")

        client.approve(int(t2_300["id"]), operator_id=300, opinion="受托人 300 通过")
        client.approve(int(t2_201["id"]), operator_id=201, opinion="同伴 201 通过")
        client.await_status(inst2, "COMPLETED")
        client.assert_terminal_clean(inst2)
    finally:
        client.disable_delegation(rule_ab_id)
        client.disable_delegation(rule_cf_id)


@case(
    id="M-08",
    group="M",
    title="前加签 + 转交 + 动态指派覆盖 FEEL + 退回直送 DIRECT_RETURN + 运行图",
    tags=["composite", "designation", "return", "feel", "graph-preview"],
    description="覆盖 C-16：ap1 前加签→转交→解锁后动态指派覆盖 FEEL 进 lowAp→退回 ap1 直送→重审跳过网关直达 lowAp 完成。",
)
def case_addsign_transfer_designation_return_composite(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure_bundle("m08-addsign-transfer-desig-ret", install_return_feel_designation_composite)
    inst_id = client.start_instance(d["id"], d["version"], variables={"amount": 2500, "level": "P7"})
    tasks = client.await_pending_tasks(inst_id, node_key="ap1", min_count=2)
    t88 = next(t for t in tasks if int(t["assigneeId"]) == 88)
    t100 = next(t for t in tasks if int(t["assigneeId"]) == 100)

    # 1. 100 前加签给 400，400 转交给 500，500 通过解除门控
    client.add_sign(inst_id, int(t100["id"]), 400, position="BEFORE", strategy="BEFORE", operator_id=100)
    t400 = next(
        t for t in client.await_pending_tasks(inst_id, node_key="ap1", min_count=3)
        if int(t["assigneeId"]) == 400
    )
    client.transfer(int(t400["id"]), 500, operator_id=400)
    t500 = client.await_until(
        lambda: next(
            (t for t in client.get_pending_tasks(inst_id, node_key="ap1") if int(t["assigneeId"]) == 500),
            None,
        ),
        desc="等待转交目标 500 待办",
    )
    client.approve(int(t500["id"]), operator_id=500, opinion="加签转交人通过")

    # 2. 88 与 100 审批通过，动态指派网关走 lowAp（覆盖 amount=2500 的 FEEL 条件）
    client.approve(int(t88["id"]), operator_id=88)
    client.approve(
        int(t100["id"]),
        operator_id=100,
        designations=[{"targetNodeKey": "gw1", "designationType": "GATEWAY_BRANCH", "values": ["lowAp"]}],
    )
    low_task = client.await_pending_tasks(inst_id, node_key="lowAp")[0]
    client.assert_graph_node_state(inst_id, "lowAp", "ACTIVE")

    # 3. lowAp 退回 ap1（DIRECT_RETURN），ap1 重审通过后直达 lowAp 完成
    client.reject_to_node(
        int(low_task["id"]),
        "ap1",
        return_mode="DIRECT_RETURN",
        opinion="退回补充后直送",
        operator_id=int(low_task["assigneeId"]),
    )
    reopened = client.await_pending_tasks(inst_id, node_key="ap1", min_count=2)
    for rt in reopened:
        client.approve(int(rt["id"]), operator_id=int(rt["assigneeId"]), opinion="补充后重审通过")

    low_again = client.await_pending_tasks(inst_id, node_key="lowAp")[0]
    client.approve(int(low_again["id"]), operator_id=int(low_again["assigneeId"]), opinion="直送重审通过")
    client.await_status(inst_id, "COMPLETED")
    client.assert_terminal_clean(inst_id)
