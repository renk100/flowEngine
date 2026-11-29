/** 模块说明：定义 ExecutionToken 的生命周期状态。 */
package com.workflow.runtime.model;

/**
 * Lifecycle state of an ExecutionToken actor.
 *
 * 概念说明：Token 的生命状态，决定 Kernel 能否继续调度它。每个 Token 独立持有状态，
 * 同一实例下可能同时存在多种状态；实例状态是汇总结果，不会反向覆盖各 Token：
 * - ACTIVE：可被 Kernel 调度（正常推进）。停在审批节点等人工处理仍是 ACTIVE，
 *   因为后续命令随时可以到达；"ACTIVE" 表示可调度，不表示正在执行。
 * - WAITING：挂起等外部事件（Join 半汇聚未凑齐、等待子流程完成），不是等人工审批。
 * - JOINING：正在参与汇聚。
 * - COMPLETED：已走到终点（或子 Scope 收口），不再调度。
 * - CANCELED：被取消（枚举预留，当前撤回只把实例置为 CANCELED）。
 *
 * 依赖说明：
 * - 仅依赖 Java 枚举能力。
 * - 用于表达 Token 是否可被 Kernel 调度。
 */
public enum TokenState {
    ACTIVE,
    WAITING,
    JOINING,
    COMPLETED,
    CANCELED
}
