/** 模块说明：定义路由策略决策结果的类型——决定节点执行后 Kernel 收到何种调度信号。 */
package com.workflow.runtime.route;

/**
 * 路由决策类型：表示"这个节点的流出线决策最终翻译成哪种 KernelSignal"。
 *
 * <p>把一个节点的流向决策抽象成四种结果，NodeExecutor 据此构造对应的
 * {@code KernelSignal}（MOVE / FORK / JOIN / NONE），从而与 Kernel 的 Token 推进解耦。</p>
 *
 * <ul>
 *   <li>{@link #MOVE}——单 Token 走向唯一目标（普通跳转 / 审批完结后去下一节点）。</li>
 *   <li>{@link #FORK}——派生多个并行子 Token（并行/包容网关分支、start/审批 PASS 扇出）。</li>
 *   <li>{@link #JOIN}——我要汇聚，需等若干分支到齐后合并（携手 fork 组动态 count）。</li>
 *   <li>{@link #NONE}——原地停留、无后续调度（如等人审批、状态未满足）。</li>
 * </ul>
 */
public enum RouteDecisionKind {
    /** 单 Token 走向唯一目标节点。 */
    MOVE,
    /** 派生多个并行子 Token 分支。 */
    FORK,
    /** 汇聚：等待若干分支到达后合并。 */
    JOIN,
    /** 无调度语义，Token 原地停留。 */
    NONE
}
