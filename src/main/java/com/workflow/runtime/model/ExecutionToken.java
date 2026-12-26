/**
 * 模块说明：定义 Token / Actor 级 ExecutionToken 的不可变状态快照。
 */
package com.workflow.runtime.model;

import com.fasterxml.jackson.annotation.JsonAlias;

import java.util.List;

/**
 * Immutable ExecutionToken state snapshot.
 *
 * 概念说明：ExecutionToken 就是"Token / Actor"——流程图上的一个光标，
 * 一个并行分支 = 一个 Token。它只回答"流程走到哪、属于谁"：
 * - currentNodeKey 是 Token 当前位置（执行图中的节点 key）。
 * - parentTokenId / childTokenIds 构成 Token 树（Fork 派生、Scope 嵌套）。
 * - tokenState 是 Token 的生命状态（ACTIVE / WAITING / COMPLETED 等）。
 * - scopeType 是 Token 所在作用域（ROOT / SUB_PROCESS / MULTI_INSTANCE）。
 * - processDefId / definitionVersion 记录 Token 绑定的流程定义版本，供恢复后加载编译制品。
 * 本类是 record（不可变）：每次推进生成新快照，旧对象不变，方便缓存与并发安全。
 *
 * 依赖说明：
 * - 依赖不可变执行图中的节点 key 定位当前位置。
 * - 不依赖 Node Executor 内部实现；Fork、Join、Scope 状态由 Token 承载。
 */
public record ExecutionToken(
        /** Token ID，全局唯一。实例启动创建根 Token（= instanceId）；fork/子流程派生新 Token。 */
        long tokenId,
        /** 父 Token ID；根 Token 为 null。fork 子 Token 与子流程 Token 指向派生来源——崩溃恢复据此重建整棵 Token 树。 */
        Long parentTokenId,
        /** 子 Token ID 列表。fork 父 Token 记录全部子分支、子流程父 Token 记录子实例 Token——"父等子完成"的树结构依据。 */
        List<Long> childTokenIds,
        /** Token 当前所在节点 key（光标）。MOVE 就是改这个字段。 */
        String currentNodeKey,
        /** Token 生命周期：ACTIVE 可被调度（停在审批节点等人工处理也算 ACTIVE，不等于正在执行）/
         *  WAITING 挂起等外部事件（Join 未凑齐、子流程未完成，不是等人工）/ JOINING 参与汇聚 /
         *  COMPLETED 已到终点 / CANCELED 取消（枚举预留）。
         *  实例终态判定 = 全部 Token 非 ACTIVE/WAITING/JOINING；各 Token 状态彼此独立，实例状态是汇总结果。 */
        TokenState tokenState,
        /** 作用域：ROOT 主流程 / SUB_PROCESS 子流程 / MULTI_INSTANCE 多实例 / COMPENSATION 补偿。
         *  走到 END 时非 ROOT 作用域生成 ScopeCompletion 通知父 Token 推进。
         *  JsonAlias 兼容字段重命名前的 WAL 快照（旧字段名 scope）。 */
        @JsonAlias("scope")
        ScopeType scopeType,
        /** Join 到达计数：并行分支每次到达汇聚节点 +1，凑够 requiredCount 才合并（随快照持久化，崩溃恢复可续算）。 */
        int joinCounter,
        /** 自环回合计数：配合节点 loopGuard 限次防死循环；离开普通节点清零，避免把不同时间的多次经过误算成循环。 */
        int loopCounter,
        /** Token 绑定的流程定义 ID——执行时按它加载编译制品，同一进程可运行多个定义。 */
        Long processDefId,
        /** 绑定的定义版本（与 processDefId 成对）：实例发起后不可变，保证历史实例永远按发起时的版本语义执行。 */
        int definitionVersion) {

    /** 方法说明：校验并复制 Token 快照，避免共享可变 child 列表。 */
    public ExecutionToken {
        if (tokenId <= 0) {
            throw new IllegalArgumentException("tokenId must be positive");
        }
        childTokenIds = List.copyOf(childTokenIds == null ? List.of() : childTokenIds);
        if (currentNodeKey == null || currentNodeKey.isBlank()) {
            throw new IllegalArgumentException("currentNodeKey is required");
        }
        if (tokenState == null) {
            throw new IllegalArgumentException("tokenState is required");
        }
        if (scopeType == null) {
            throw new IllegalArgumentException("scopeType is required");
        }
        if (joinCounter < 0) {
            throw new IllegalArgumentException("joinCounter cannot be negative");
        }
        if (loopCounter < 0) {
            throw new IllegalArgumentException("loopCounter cannot be negative");
        }
    }

    /** 兼容构造函数：无定义绑定的 Token（测试和旧调用使用）。 */
    public ExecutionToken(
            long tokenId,
            Long parentTokenId,
            List<Long> childTokenIds,
            String currentNodeKey,
            TokenState tokenState,
            ScopeType scopeType,
            int joinCounter,
            int loopCounter) {
        this(tokenId, parentTokenId, childTokenIds, currentNodeKey,
                tokenState, scopeType, joinCounter, loopCounter, null, 0);
    }

    /** 方法说明：创建流程实例的根 Token（无定义绑定）。 */
    public static ExecutionToken root(long tokenId, String currentNodeKey) {
        return root(tokenId, currentNodeKey, null, 0);
    }

    /** 方法说明：创建流程实例的根 Token，并绑定流程定义版本。 */
    public static ExecutionToken root(long tokenId, String currentNodeKey, Long processDefId, int definitionVersion) {
        return new ExecutionToken(
                tokenId,
                null,
                List.of(),
                currentNodeKey,
                TokenState.ACTIVE,
                ScopeType.ROOT,
                0,
                0,
                processDefId,
                definitionVersion);
    }

    /** 方法说明：创建带父 Token 关系的子 Token（无定义绑定，继承父作用域）。 */
    public static ExecutionToken child(
            long tokenId,
            long parentTokenId,
            String currentNodeKey,
            ScopeType scopeType) {
        return child(tokenId, parentTokenId, currentNodeKey, scopeType, null, 0);
    }

    /** 方法说明：创建带父 Token 关系的子 Token，并绑定流程定义版本。 */
    public static ExecutionToken child(
            long tokenId,
            long parentTokenId,
            String currentNodeKey,
            ScopeType scopeType,
            Long processDefId,
            int definitionVersion) {
        if (parentTokenId <= 0) {
            throw new IllegalArgumentException("parentTokenId must be positive");
        }
        return new ExecutionToken(
                tokenId,
                parentTokenId,
                List.of(),
                currentNodeKey,
                TokenState.ACTIVE,
                scopeType,
                0,
                0,
                processDefId,
                definitionVersion);
    }

    /** 方法说明：返回带子 Token 列表的新快照，原对象不变。 */
    public ExecutionToken withChildren(List<Long> childTokenIds) {
        return new ExecutionToken(
                tokenId,
                parentTokenId,
                childTokenIds,
                currentNodeKey,
                tokenState,
                scopeType,
                joinCounter,
                loopCounter,
                processDefId,
                definitionVersion);
    }

    /**
     * 方法说明：返回移动到新节点后的 Token 快照，原对象不变。
     * <p>跨节点移动（{@code nextNodeKey != currentNodeKey}）时将 {@code loopCounter} 清零，
     * 确保 SYNC / ASYNC / 子流程恢复 / Join 汇聚等所有路径在离开原节点时不会把旧节点的自环计数带到下一节点；
     * 同节点自环移动时保留 {@code loopCounter}，以便继续按节点 {@code loopGuard} 限次。</p>
     */
    public ExecutionToken moveTo(String nextNodeKey) {
        int nextLoopCounter = (nextNodeKey != null && nextNodeKey.equals(currentNodeKey)) ? loopCounter : 0;
        return new ExecutionToken(
                tokenId,
                parentTokenId,
                childTokenIds,
                nextNodeKey,
                tokenState,
                scopeType,
                joinCounter,
                nextLoopCounter,
                processDefId,
                definitionVersion);
    }

    /** 方法说明：返回更新 Token 状态后的 Token 快照，原对象不变。 */
    public ExecutionToken withTokenState(TokenState newTokenState) {
        return new ExecutionToken(
                tokenId,
                parentTokenId,
                childTokenIds,
                currentNodeKey,
                newTokenState,
                scopeType,
                joinCounter,
                loopCounter,
                processDefId,
                definitionVersion);
    }

    /** 方法说明：返回更新 Join 计数后的 Token 快照，原对象不变。 */
    public ExecutionToken withJoinCounter(int newJoinCounter) {
        return new ExecutionToken(
                tokenId,
                parentTokenId,
                childTokenIds,
                currentNodeKey,
                tokenState,
                scopeType,
                newJoinCounter,
                loopCounter,
                processDefId,
                definitionVersion);
    }

    /** 方法说明：返回更新自动循环计数后的不可变 Token 快照。 */
    public ExecutionToken withLoopCounter(int newLoopCounter) {
        return new ExecutionToken(
                tokenId,
                parentTokenId,
                childTokenIds,
                currentNodeKey,
                tokenState,
                scopeType,
                joinCounter,
                newLoopCounter,
                processDefId,
                definitionVersion);
    }

    /** 方法说明：返回重绑定流程定义版本后的不可变 Token 快照，用于 v1→v2 在途实例原子升级。 */
    public ExecutionToken withDefinitionBinding(Long newProcessDefId, int newVersion) {
        return new ExecutionToken(
                tokenId,
                parentTokenId,
                childTokenIds,
                currentNodeKey,
                tokenState,
                scopeType,
                joinCounter,
                loopCounter,
                newProcessDefId,
                newVersion);
    }
}
