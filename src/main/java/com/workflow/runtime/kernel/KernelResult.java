/** 模块说明：定义 Workflow Kernel 单次调度后的结果。 */
package com.workflow.runtime.kernel;

import com.workflow.changeset.ChangeSet;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.KernelSignal;

import java.util.List;

/**
 * Workflow Kernel 单次调度后的不可变结果。
 *
 * 概念说明：一次 dispatch（单步调度）的完整产出，调用方（如 WorkflowInstanceService）拿到后：
 * - token：调度后的主 Token（MOVE 后 / Fork 后的首个子 Token）。
 * - forkedTokens：Fork 额外产生的子 Token（需逐个持久化）。
 * - parentToken：Fork 后带 childTokenIds 的父 Token 快照（必须与子 Token 一起持久化）。
 * - changeSet：本次调度的持久化单位，进 WAL / WriteBuffer。
 * - signals：节点发出的调度信号（schedule 循环据此决定是否继续自动流转）。
 * - scopeCompletion：子 Scope 完成事件（非 ROOT 作用域走到 END 时产生）。
 *
 * 依赖说明：
 * - `token` 是调度后的主 Token 快照（移动后的 Token 或 Fork 后的首个子 Token）。
 * - `forkedTokens` 是 Fork 产生的额外子 Token 列表（非 Fork 场景为空）。
 * - `parentToken` 是 Fork 后带有 childTokenIds 的父快照，必须与子 Token 一起持久化。
 * - `changeSet` 是 WAL 和 WriteBuffer 的持久化单位。
 * - `signals` 用于继续派发 Fork、Join 或普通跳转。
 */
public record KernelResult(
        ExecutionToken token,
        List<ExecutionToken> forkedTokens,
        ChangeSet changeSet,
        List<KernelSignal> signals,
        ExecutionToken parentToken,
        ScopeCompletion scopeCompletion) {

    /** 兼容旧构造函数，forkedTokens 默认为空。 */
    public KernelResult(ExecutionToken token, ChangeSet changeSet, List<KernelSignal> signals) {
        this(token, List.of(), changeSet, signals, null, null);
    }

    /** 方法说明：校验调度结果，并复制 Token 和信号列表以保持结果不可变。 */
    public KernelResult {
        if (token == null) {
            throw new IllegalArgumentException("token is required");
        }
        if (changeSet == null) {
            throw new IllegalArgumentException("changeSet is required");
        }
        forkedTokens = List.copyOf(forkedTokens == null ? List.of() : forkedTokens);
        signals = List.copyOf(signals == null ? List.of() : signals);
    }

    /** 方法说明：判断本次调度是否产生了 Fork 子 Token。 */
    public boolean hasFork() {
        return !forkedTokens.isEmpty();
    }
}
