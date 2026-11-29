/** 模块说明：定义 Node Executor 输出给 Workflow Kernel 的执行结果。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;

import java.util.List;

/**
 * Node Executor output frame.
 *
 * 概念说明：节点对 Kernel 的"回信"，只有两样东西：
 * - changeSet：这次执行改了啥（任务状态 / 新任务 / 变量 / 审计 / Join 到达等），是持久化单位。
 * - signals：节点想干嘛（MOVE 往前走 / FORK 派生并行分支 / JOIN 汇聚 / SPAWN_SCOPE 开子流程 / NONE 停留）。
 * Kernel 收到后按信号推进 / 派生 / 汇聚 Token。
 *
 * 依赖说明：
 * - `ChangeSet` 交给 WAL / WriteBuffer 持久化。
 * - `KernelSignal` 交给 Workflow Kernel 执行跨节点调度。
 */
public record NodeExecutionResult(ChangeSet changeSet, List<KernelSignal> signals) {

    /** 方法说明：校验输出并复制调度信号，保证结果可安全传递给 Kernel。 */
    public NodeExecutionResult {
        if (changeSet == null) {
            throw new IllegalArgumentException("changeSet is required");
        }
        signals = List.copyOf(signals == null ? List.of() : signals);
    }
}
