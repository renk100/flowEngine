/** 模块说明：定义节点执行器的最小执行接口。 */
package com.workflow.runtime.node;

/**
 * Narrow contract implemented by concrete node executors.
 *
 * 概念说明：NodeExecutor 是"节点执行器"——每种节点一个实现
 * （ApprovalNodeExecutor 审批 / GatewayNodeExecutor 网关 / StartNodeExecutor / EndNodeExecutor /
 * SubProcessNodeExecutor / MultiInstanceNodeExecutor）。
 * 铁律：节点只处理节点内部逻辑（任务位图、签核策略、生成信号），
 * 不直接操作 Workflow 生命周期或 Token Tree（那是 Kernel 和 ExecutionTokenManager 的事）。
 *
 * 依赖说明：
 * - 输入由 Workflow Kernel 构造（NodeExecutionCommand 信封）。
 * - 输出必须是确定性 ChangeSet 和 Kernel 调度信号，不直接操作 Workflow Kernel 或持久化。
 */
public interface NodeExecutor {

    /** 方法说明：执行一个节点内部命令批次，并返回持久化变更和调度信号。 */
    NodeExecutionResult execute(NodeExecutionCommand command);
}
