/** 模块说明：定义流程引擎支持的节点类型枚举。 */
package com.workflow.common.enums;

/**
 * 流程节点类型枚举。
 *
 * 依赖说明：
 * - 区分审批、网关、子流程、多实例等节点类型，替代单一的 SignStrategyType。
 * - Compiler 按 NodeType 生成不同的编译制品，DefinitionScopedNodeExecutorRouter 按 NodeType 路由到不同 NodeExecutor。
 */
public enum NodeType {
    /** 起始节点：自动流转到下一节点，不产生任务。 */
    START,
    /** 终止节点：标记终态，结束 Token。 */
    END,
    /** 审批节点：产生人工任务，按签核策略决定通过或驳回。 */
    APPROVAL,
    /** 排他网关：选择唯一一条路径前进。 */
    EXCLUSIVE_GATEWAY,
    /** 包容网关：同时进入多个满足条件的分支。 */
    INCLUSIVE_GATEWAY,
    /** 并行网关：Fork 到所有出边或 Join 汇聚。 */
    PARALLEL_GATEWAY,
    /** 汇聚网关：等待多个分支到达后合并为一条 Token。 */
    JOIN_GATEWAY,
    /** 子流程节点：在 Token Tree 中创建 SUB_PROCESS Scope 子 Token。 */
    SUBPROCESS,
    /** 多实例节点：为每个实例创建 MULTI_INSTANCE Scope 子 Token。 */
    MULTI_INSTANCE,
    /** 服务任务节点：调用外部服务，不产生人工任务。 */
    SERVICE_TASK,
    /** 脚本节点：执行表达式或脚本，不产生人工任务。 */
    SCRIPT,
    /** 定时节点：等待指定时间后继续。 */
    TIMER
}
