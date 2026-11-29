/** 模块说明：定义 ExecutionToken 所在作用域类型。 */
package com.workflow.runtime.model;

/**
 * Scope type carried by an ExecutionToken.
 *
 * 概念说明：Token 所在的作用域层级：
 * - ROOT：主流程作用域。
 * - SUB_PROCESS：子流程作用域（子 Token 走到 END 时，Kernel 生成 ScopeCompletion 通知父作用域）。
 * - MULTI_INSTANCE：多实例作用域（每个实例一个子 Token，需全部完成后汇聚回父）。
 * - COMPENSATION：补偿作用域。
 * 作用域决定了 Token 树的结构关系和收口语义。
 *
 * 依赖说明：
 * - 仅依赖 Java 枚举能力。
 * - 后续可扩展为 subprocess、multi-instance 和 compensation scope 的调度依据。
 */
public enum ScopeType {
    ROOT,
    SUB_PROCESS,
    MULTI_INSTANCE,
    COMPENSATION
}
