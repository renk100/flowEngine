"""嵌套 Fork-Join 与多子流程同步/异步用例（F 组）。"""

from __future__ import annotations

from ..client import WorkflowAssertionError, WorkflowClient
from ..definitions import (
    DefinitionCache,
    install_parallel_async_subprocess,
    install_sync_any_subprocess,
    single_branch_inner_join_def,
    three_level_nested_fork_join_def,
)
from ..registry import case


@case(id="F-02", group="F", title="三层嵌套并行 Fork-Join 完整收敛", tags=["fork-join"])
def case_three_level_fork_join(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("fork-join-3level", "三层嵌套 Fork-Join", three_level_nested_fork_join_def)
    inst_id = client.start_instance(d["id"], d["version"])
    for key, op in [("l3a", 88), ("l3b", 100), ("l2b", 101), ("l1b", 102)]:
        task = client.await_pending_tasks(inst_id, node_key=key)[0]
        client.approve(task["id"], operator_id=op)
    final_task = client.await_pending_tasks(inst_id, node_key="finalAp")[0]
    client.approve(final_task["id"], operator_id=88)
    client.await_status(inst_id, "COMPLETED")
    client.assert_terminal_clean(inst_id)


@case(id="F-03", group="F", title="单分支内层包容 Join 直通不阻塞外层", tags=["fork-join"])
def case_single_branch_inner_join(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("single-inner-join", "单分支内层 Join", single_branch_inner_join_def)
    inst_id = client.start_instance(d["id"], d["version"], variables={"x": 1, "y": 0})
    in_a = client.await_pending_tasks(inst_id, node_key="inA")[0]
    outer_ap = client.await_pending_tasks(inst_id, node_key="outerAp")[0]
    client.approve(in_a["id"], operator_id=88)
    client.approve(outer_ap["id"], operator_id=101)
    client.await_status(inst_id, "COMPLETED")
    client.assert_terminal_clean(inst_id)


@case(id="F-04", group="F", title="同步多子流程 ANY 完成即自动取消剩余兄弟", tags=["subprocess"])
def case_sync_any_subprocess(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure_bundle("sync-any-sub", install_sync_any_subprocess)
    inst_id = client.start_instance(d["id"], d["version"])
    subs = client.await_sub_processes(inst_id, min_count=3)
    first_child_id = int(subs[0]["childInstanceId"])
    child_task = client.await_pending_tasks(first_child_id, node_key="a1")[0]
    client.approve(child_task["id"], operator_id=88)
    after = client.await_pending_tasks(inst_id, node_key="after")[0]
    client.await_until(
        lambda: all(
            s.get("status") in ("COMPLETED", "CANCELED", "CANCELLED")
            for s in client.get_sub_processes(inst_id)
        ),
        desc="兄弟子流程自动取消收敛",
    )
    client.approve(after["id"], operator_id=101)
    client.await_status(inst_id, "COMPLETED")
    client.assert_terminal_clean(inst_id)


@case(id="F-05", group="F", title="异步不阻塞子流程父先完成且子回调收敛", tags=["subprocess", "async"])
def case_async_subprocess_non_blocking(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure_bundle("parallel-async-sub", install_parallel_async_subprocess)
    inst_id = client.start_instance(d["id"], d["version"])
    subs = client.await_sub_processes(inst_id, min_count=1)
    child_id = int(subs[0]["childInstanceId"])
    sibling = client.await_pending_tasks(inst_id, node_key="sibling")[0]
    client.approve(sibling["id"], operator_id=100)
    after = client.await_pending_tasks(inst_id, node_key="after")[0]
    client.approve(after["id"], operator_id=101)
    client.await_status(inst_id, "COMPLETED")
    # 异步子流程此时仍独立运行，随后完成它不应异常或污染父实例
    child_task = client.await_pending_tasks(child_id, node_key="childAp")[0]
    client.approve(child_task["id"], operator_id=88)
    client.await_status(child_id, "COMPLETED")
    client.assert_terminal_clean(child_id)
    if client.get_status(inst_id) != "COMPLETED":
        raise WorkflowAssertionError("异步子流程完成后父实例状态异常")
