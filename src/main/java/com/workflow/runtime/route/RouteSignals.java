/** 模块说明：把路由策略的决策结果翻译成 KernelSignal——NodeExecutor 与 Kernel 的衔接层。 */
package com.workflow.runtime.route;

import com.workflow.runtime.node.KernelSignal;
import com.workflow.runtime.model.ScopeType;

import java.util.List;

/**
 * 路由决策 → 调度信号的翻译器。一个 {@link RouteDecision} 对应一个（或一组）{@link KernelSignal}，
 * NodeExecutor 拿到策略决策后调用本类转为 Kernel 能理解的下一次调度信号。
 *
 * <p><strong>join 汇聚登记的关键</strong>：决策若为"网关 fork"（{@link RouteDecision#joinCounted()} 为 true），
 * 翻译时用 targets.size() 作为 {@code expectedJoinCount} 传给 Kernel，使下游 join 能按实际
 * 并行分支数动态汇聚（包容网关死锁修复的基础）；普通扇出（start/审批 PASS 多线）不登记，
 * join 对它们 direct pass-through。</p>
 */
public final class RouteSignals {

    /** 方法说明：工具类私有构造器，禁止实例化。 */
    private RouteSignals() {
    }

    /** 方法说明：把路由决策翻译为调度信号列表（通常一个决策对应一个信号）。 */
    public static List<KernelSignal> toSignals(RouteDecision decision, ScopeType scopeType) {
        switch (decision.kind()) {
            case MOVE:
                // 单目标：Token 走向唯一目标，chainDepth 限制后续自动流转步数。
                return List.of(KernelSignal.moveTo(decision.firstTarget(), decision.chainDepth()));
            case FORK:
                // 多目标并行派生：网关 fork 登记 expectedJoinCount（实际分支数），普通扇出为 0。
                int expected = decision.joinCounted() ? decision.targets().size() : 0;
                return List.of(KernelSignal.fork(decision.targets(), scopeType, decision.chainDepth(), expected));
            case JOIN:
                // 汇聚：声明需若干分支到齐后合并（真实收敛由 Kernel 按 fork 组动态判定）。
                return List.of(KernelSignal.join(decision.firstTarget(), Math.max(decision.joinRequiredCount(), 1)));
            case NONE:
            default:
                // 无调度语义：Token 原地停留（等人审批/状态未满足）。
                return List.of(KernelSignal.none());
        }
    }
}
