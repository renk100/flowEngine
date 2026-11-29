/** 模块说明：定义 Node Executor 交还给 Workflow Kernel 的调度信号。 */
package com.workflow.runtime.node;

import java.util.List;
import com.workflow.runtime.model.ScopeType;

/**
 * Scheduling signal emitted by Node Executor.
 *
 * 概念说明：节点对 Kernel 的"调度请求"，共五种：
 * - MOVE：把 Token 走到 targetNodeKey（普通跳转 / 审批完结后去下一节点）。
 * - FORK：派生 N 个并行子 Token（forkTargetNodeKeys，并行网关分支）。
 * - JOIN：我要汇聚，需 requiredJoinCount 个分支到齐后合并。
 * - SPAWN_SCOPE：开启子作用域（子流程 / 多实例）。
 * - NONE：原地停留（如等人审批）。
 * chainDepth 表示"自动流转还能连续走几步"，用于限制失控链路；requiresScheduling=false 表示无需调度。
 */
public record KernelSignal(
        SignalType type,
        //单目标节点的 key。仅 MOVE/SPAWN_SCOPE 用（如审批通过 → 去"approval2"）；其余类型为 null
        String targetNodeKey,
        //多目标列表（并行扇出用）。仅 FORK 用（如并行网关 → 同时激活 finance/hr）；其余为空列表
        List<String> forkTargetNodeKeys,
        //汇聚需到齐数（几个分支到了才合并）。仅 JOIN 用（如 2 个分支到齐后才 continue）
        int requiredJoinCount,
        //	是否需要 Kernel 执行调度。MOVE/FORK/SPAWN/JOIN = true；NONE = false——false 时 Kernel 原地等，不动 Token
        boolean requiresScheduling,
        //剩余自动流转步数。防失控链的预算：>0 才允许继续自动流转；0 表示链深耗尽停止跟随
        int chainDepth,
        //子作用域类型（ROOT/SUB_PROCESS/MULTI_INSTANCE）。仅 SPAWN_SCOPE 用——开启新子流程/多实例作用域
        ScopeType scopeType,
        int expectedJoinCount) {

    public enum SignalType {
        MOVE,
        FORK,
        JOIN,
        SPAWN_SCOPE,
        NONE
    }

    /** 方法说明：校验 Kernel 调度信号的合法性。 */
    public KernelSignal {
        forkTargetNodeKeys = List.copyOf(forkTargetNodeKeys == null ? List.of() : forkTargetNodeKeys);
        if (requiresScheduling && type == SignalType.MOVE && (targetNodeKey == null || targetNodeKey.isBlank())) {
            throw new IllegalArgumentException("targetNodeKey is required when MOVE scheduling is needed");
        }
        if (chainDepth < 0) {
            throw new IllegalArgumentException("chainDepth cannot be negative");
        }
        if (expectedJoinCount < 0) {
            throw new IllegalArgumentException("expectedJoinCount cannot be negative");
        }
        // 仅网关类 FORK 才登记 join 汇聚（expectedJoinCount>0 = 网关分支，需等 join）；
        // 普通扇出（start/审批 PASS 多条线）与多实例 scope 不参与 join 汇聚等待。
        if (type == SignalType.FORK && expectedJoinCount > 0) {
            int branches = forkTargetNodeKeys.size();
            if (expectedJoinCount != branches) {
                throw new IllegalArgumentException(
                        "expectedJoinCount must equal fork branch count: expected=" + expectedJoinCount
                                + " actual=" + branches);
            }
        }
    }

    /** 兼容旧构造函数。 */
    public KernelSignal(String targetNodeKey, boolean requiresScheduling, int chainDepth) {
        this(requiresScheduling ? SignalType.MOVE : SignalType.NONE, targetNodeKey, List.of(), 0,
                requiresScheduling, chainDepth, null, 0);
    }

    /** 方法说明：创建移动到目标节点的 Kernel 调度信号。 */
    public static KernelSignal moveTo(String targetNodeKey) {
        return moveTo(targetNodeKey, 0);
    }

    /** 方法说明：创建带自动流转深度限制的 Kernel 调度信号。 */
    public static KernelSignal moveTo(String targetNodeKey, int chainDepth) {
        return new KernelSignal(SignalType.MOVE, targetNodeKey, List.of(), 0, true, chainDepth, null, 0);
    }

    /** 方法说明：创建并行 Fork 信号。 */
    public static KernelSignal fork(List<String> targetNodeKeys) {
        if (targetNodeKeys == null || targetNodeKeys.isEmpty()) {
            throw new IllegalArgumentException("forkTargetNodeKeys must not be empty");
        }
        return fork(targetNodeKeys, null);
    }

    /** 方法说明：创建带作用域类型的并行派生信号，用于 MultiInstance 子 Token 隔离。 */
    public static KernelSignal fork(List<String> targetNodeKeys, ScopeType scopeType) {
        return fork(targetNodeKeys, scopeType, 0);
    }

    /** 方法说明：创建带作用域类型和自动流转深度的并行派生信号，分支子 Token 会沿 MOVE 自动流转。
     *  <p>本重载用于普通扇出（start/审批 PASS 多线）与多实例 scope，不参与 join 汇聚等待。</p> */
    public static KernelSignal fork(List<String> targetNodeKeys, ScopeType scopeType, int chainDepth) {
        return fork(targetNodeKeys, scopeType, chainDepth, 0);
    }

    /** 方法说明：创建带预期 join 汇聚分支数的并行派生信号（仅网关类 fork 使用）。
     *  <p>{@code expectedJoinCount} = 本次 fork 实际派生出的分支数（条件只算命中的）。join 在汇聚时
     *  从该值读取需要等待的分支数，而非编译期静态入边数——正是"包容网关条件分支实际走几条
     *  运行时才确定、死锁修复"的关键。</p> */
    public static KernelSignal fork(List<String> targetNodeKeys, ScopeType scopeType,
                                    int chainDepth, int expectedJoinCount) {
        if (targetNodeKeys == null || targetNodeKeys.isEmpty()) {
            throw new IllegalArgumentException("forkTargetNodeKeys must not be empty");
        }
        return new KernelSignal(SignalType.FORK, null, targetNodeKeys, 0, true, chainDepth, scopeType,
                expectedJoinCount);
    }

    /** 方法说明：创建 Join 汇聚信号。 */
    public static KernelSignal join(String targetNodeKey, int requiredJoinCount) {
        if (targetNodeKey == null || targetNodeKey.isBlank()) {
            throw new IllegalArgumentException("targetNodeKey is required for JOIN signal");
        }
        if (requiredJoinCount <= 0) {
            throw new IllegalArgumentException("requiredJoinCount must be positive");
        }
        return new KernelSignal(SignalType.JOIN, targetNodeKey, List.of(), requiredJoinCount, true, 0, null, 0);
    }

    /** 方法说明：创建子流程或多实例 Scope 派生信号。 */
    public static KernelSignal spawnScope(String targetNodeKey, ScopeType scopeType) {
        return spawnScope(targetNodeKey, scopeType, 0);
    }

    /** 方法说明：创建带自动流转深度的子流程或多实例 Scope 派生信号。 */
    public static KernelSignal spawnScope(String targetNodeKey, ScopeType scopeType, int chainDepth) {
        if (targetNodeKey == null || targetNodeKey.isBlank() || scopeType == null) {
            throw new IllegalArgumentException("targetNodeKey and scopeType are required");
        }
        return new KernelSignal(SignalType.SPAWN_SCOPE, targetNodeKey, List.of(), 0, true, chainDepth, scopeType, 0);
    }

    /** 方法说明：创建无后续调度的 Kernel 信号，用于节点停留或终态。 */
    public static KernelSignal none() {
        return new KernelSignal(SignalType.NONE, null, List.of(), 0, false, 0, null, 0);
    }
}
