/** 模块说明：定义 Workflow Kernel 的调度入口契约。 */
package com.workflow.runtime.kernel;

import com.workflow.common.enums.TransitionMode;
import com.workflow.runtime.node.NodeExecutionCommand;

/**
 * Workflow Kernel 调度入口契约。
 *
 * 依赖说明：
 * - dispatch 是单步调度：执行一个节点并返回 Token 推进结果。
 * - schedule 是完整调度循环：Load Token -> Execute Node -> Move/Fork/Merge -> Persist ChangeSet。
 * - schedule(command, mode) 按定义级流转模式决定调度边界：
 *   SYNC 走完整调度循环（整条自动链一个 WAL 单元）；ASYNC 只跑节点决策
 *   （dispatch + 信号解释 + 激活意图收集），下游由异步驱动续跑。
 * - seedJoinArrival 供恢复编排重建半汇聚状态，幂等且不触发阈值判定。
 * - seedForkGroup 供恢复编排重建网关 fork 组配额（expected/dropped），保证重启后 Join
 *   仍按实际派生分支数汇聚。
 */
public interface WorkflowKernel {

    /** 方法说明：调度一次节点执行，并返回 Token 推进结果。 */
    KernelResult dispatch(NodeExecutionCommand command);

    /** 方法说明：完整调度循环，从加载 Token 到持久化 ChangeSet（默认实现委托给 dispatch）。 */
    default KernelResult schedule(NodeExecutionCommand command) {
        return dispatch(command);
    }

    /** 方法说明：按流转模式调度——SYNC=整条自动链原子跑完；ASYNC=只跑节点决策并产出激活意图。
     * 默认实现不区分模式（单步调度），由 DefaultWorkflowKernel 按模式实现真实语义。 */
    default KernelResult schedule(NodeExecutionCommand command, TransitionMode mode) {
        return schedule(command);
    }

    /** 方法说明：恢复编排重建 Join 半汇聚状态，幂等且不触发阈值判定。 */
    default void seedJoinArrival(Long instanceId, String joinNodeKey, long tokenId) {
        throw new UnsupportedOperationException("Join 半汇聚重建未实现");
    }

    /** 方法说明：恢复编排重建网关 fork 组配额，幂等且不触发汇聚判定。 */
    default void seedForkGroup(long forkTokenId, int expectedCount, int droppedCount) {
        throw new UnsupportedOperationException("网关 fork 组重建未实现");
    }

    /** 方法说明：恢复编排重建网关 fork 组元数据（外层父 Token 与网关节点 key），支持嵌套 Fork-Join 崩溃恢复。 */
    default void seedForkGroupMeta(long forkTokenId, Long outerParentTokenId, String forkNodeKey) {
    }
}
