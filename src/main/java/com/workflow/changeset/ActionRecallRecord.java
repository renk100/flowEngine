/** 模块说明：定义任务/动作级撤回的可逆操作快照，随 ChangeSet/WAL 原子提交。 */
package com.workflow.changeset;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.workflow.common.enums.ActionType;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 动作级撤回（取回）可逆操作台账。
 *
 * <p>在热路径（审批/驳回/转办/加签/退回/跳审及子流程恢复）调度完成时从 {@link ChangeSet} 和
 * {@link com.workflow.runtime.kernel.KernelResult} 纯内存构造，随原 ChangeSet 进入同一 WAL/WriteBuffer，
 * 热路径零额外同步 DB I/O。</p>
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ActionRecallRecord(
        /** 台账记录主键 ID（Snowflake）。 */
        long id,
        /** 所属流程实例 ID。 */
        long instanceId,
        /** 源任务 ID（对于 SUB_PROCESS_RESUME 记录，存放已完成并唤醒父流程的子实例 ID）。 */
        long taskId,
        /** 动作发生时的节点实例 ID。 */
        long nodeId,
        /** 动作发生时的节点定义 Key。 */
        String nodeDefKey,
        /** 关联的流转令牌（Token）ID。 */
        long tokenId,
        /** 操作类型编码（如 APPROVE / REJECT / TRANSFER / ADD_SIGN / REJECT_TO_NODE / JUMP_TO_NODE / SUB_PROCESS_RESUME）。 */
        String action,
        /** 发起该动作的操作人用户 ID（系统自动动作可为 null）。 */
        Long operatorId,
        /** 动作执行前 Token 所在节点定义 Key。 */
        String beforeNodeKey,
        /** 动作执行前 Token 状态。 */
        String beforeTokenState,
        /** 动作执行后 Token 所在节点定义 Key。 */
        String afterNodeKey,
        /** 动作执行后 Token 状态。 */
        String afterTokenState,
        /** 该动作是否导致源节点结束。 */
        boolean nodeTerminated,
        /** 该动作是否导致流程实例进入终态。 */
        boolean instanceTerminated,
        /** 动作执行后的流程实例状态。 */
        String afterInstanceStatus,
        /** 本动作触发的任务状态变更列表（用于撤回时还原源任务及兄弟任务状态）。 */
        List<TaskTransition> taskTransitions,
        /** 本动作新派生的任务列表（用于撤回时校验无操作并作废）。 */
        List<SpawnedTask> spawnedTasks,
        /** 本动作修改的流程变量前后值快照（用于撤回时安全回滚变量）。 */
        List<VariableSnapshot> variableSnapshots,
        /** 本动作触发启动的子流程实例 ID 列表（用于撤回时校验并逆向取消子流程）。 */
        List<Long> launchedChildInstanceIds,
        /** 本动作经并行网关/扇出派生的分支 Token 快照列表。 */
        List<ForkedTokenSnapshot> forkedTokens,
        /** 本动作流向尚未收敛的汇聚网关时写入的半汇聚记录（允许撤回时撤销）。 */
        List<JoinArrivalSnapshot> joinArrivals,
        /** 是否包含不可逆外部副作用（为 true 时禁止撤回）。 */
        boolean hasIrreversibleSideEffect,
        /** 台账状态（ACTIVE：有效可查；RECALLED：已撤回）。 */
        String status,
        /** 对应 WAL 日志序号（用于按严格时间序判定是否发生后续动作）。 */
        long actionLsn,
        /** 记录创建时间。 */
        LocalDateTime createdAt,
        /** 动作前实例表单头修订 ID（可选，用于撤回时同步回滚 form_data_head）。 */
        Long beforeFormRevisionId,
        /** 动作产生的新表单修订 ID（可选）。 */
        Long afterFormRevisionId) {

    /** 兼容 25 参历史构造器（无表单修订回滚信息）。 */
    public ActionRecallRecord(
            long id, long instanceId, long taskId, long nodeId, String nodeDefKey, long tokenId,
            String action, Long operatorId, String beforeNodeKey, String beforeTokenState,
            String afterNodeKey, String afterTokenState, boolean nodeTerminated, boolean instanceTerminated,
            String afterInstanceStatus, List<TaskTransition> taskTransitions, List<SpawnedTask> spawnedTasks,
            List<VariableSnapshot> variableSnapshots, List<Long> launchedChildInstanceIds,
            List<ForkedTokenSnapshot> forkedTokens, List<JoinArrivalSnapshot> joinArrivals,
            boolean hasIrreversibleSideEffect, String status, long actionLsn, LocalDateTime createdAt) {
        this(id, instanceId, taskId, nodeId, nodeDefKey, tokenId, action, operatorId,
                beforeNodeKey, beforeTokenState, afterNodeKey, afterTokenState,
                nodeTerminated, instanceTerminated, afterInstanceStatus,
                taskTransitions, spawnedTasks, variableSnapshots, launchedChildInstanceIds,
                forkedTokens, joinArrivals, hasIrreversibleSideEffect, status, actionLsn, createdAt, null, null);
    }

    /** 兼容 24 参历史构造器（无未收敛 Join 到达列表，默认空列表）。 */
    public ActionRecallRecord(
            long id, long instanceId, long taskId, long nodeId, String nodeDefKey, long tokenId,
            String action, Long operatorId, String beforeNodeKey, String beforeTokenState,
            String afterNodeKey, String afterTokenState, boolean nodeTerminated, boolean instanceTerminated,
            String afterInstanceStatus, List<TaskTransition> taskTransitions, List<SpawnedTask> spawnedTasks,
            List<VariableSnapshot> variableSnapshots, List<Long> launchedChildInstanceIds,
            List<ForkedTokenSnapshot> forkedTokens, boolean hasIrreversibleSideEffect,
            String status, long actionLsn, LocalDateTime createdAt) {
        this(id, instanceId, taskId, nodeId, nodeDefKey, tokenId, action, operatorId,
                beforeNodeKey, beforeTokenState, afterNodeKey, afterTokenState,
                nodeTerminated, instanceTerminated, afterInstanceStatus,
                taskTransitions, spawnedTasks, variableSnapshots, launchedChildInstanceIds,
                forkedTokens, List.of(), hasIrreversibleSideEffect, status, actionLsn, createdAt, null, null);
    }

    /** 方法说明：确保所有集合字段不可变，空列表安全兜底。 */
    public ActionRecallRecord {
        taskTransitions = List.copyOf(taskTransitions == null ? List.of() : taskTransitions);
        spawnedTasks = List.copyOf(spawnedTasks == null ? List.of() : spawnedTasks);
        variableSnapshots = List.copyOf(variableSnapshots == null ? List.of() : variableSnapshots);
        launchedChildInstanceIds = List.copyOf(
                launchedChildInstanceIds == null ? List.of() : launchedChildInstanceIds);
        forkedTokens = List.copyOf(forkedTokens == null ? List.of() : forkedTokens);
        joinArrivals = List.copyOf(joinArrivals == null ? List.of() : joinArrivals);
        if (status == null || status.isBlank()) {
            status = "ACTIVE";
        }
    }

    /** 方法说明：判断动作是否属于支持用户发起撤回的操作类型。 */
    public static boolean isRecallableUserAction(ActionType action) {
        return action == ActionType.APPROVE
                || action == ActionType.REJECT
                || action == ActionType.TRANSFER
                || action == ActionType.ADD_SIGN
                || action == ActionType.REJECT_TO_NODE
                || action == ActionType.JUMP_TO_NODE;
    }

    /** 方法说明：WAL 提交拿到实际 LSN 后绑定该记录的 actionLsn。 */
    public ActionRecallRecord withActionLsn(long lsn) {
        return new ActionRecallRecord(
                id, instanceId, taskId, nodeId, nodeDefKey, tokenId, action, operatorId,
                beforeNodeKey, beforeTokenState, afterNodeKey, afterTokenState,
                nodeTerminated, instanceTerminated, afterInstanceStatus,
                taskTransitions, spawnedTasks, variableSnapshots,
                launchedChildInstanceIds, forkedTokens, joinArrivals, hasIrreversibleSideEffect,
                status, lsn, createdAt, beforeFormRevisionId, afterFormRevisionId);
    }

    /** 方法说明：返回更新状态（ACTIVE / RECALLED）后的不可变副本。 */
    public ActionRecallRecord withStatus(String newStatus) {
        return new ActionRecallRecord(
                id, instanceId, taskId, nodeId, nodeDefKey, tokenId, action, operatorId,
                beforeNodeKey, beforeTokenState, afterNodeKey, afterTokenState,
                nodeTerminated, instanceTerminated, afterInstanceStatus,
                taskTransitions, spawnedTasks, variableSnapshots,
                launchedChildInstanceIds, forkedTokens, joinArrivals, hasIrreversibleSideEffect,
                newStatus, actionLsn, createdAt, beforeFormRevisionId, afterFormRevisionId);
    }

    /** 任务状态跃迁（用于撤回时精确还原源任务及同批被自动作废的兄弟任务）。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record TaskTransition(
            /** 任务 ID。 */
            long taskId,
            /** 动作执行前的任务状态码。 */
            int oldStatus,
            /** 动作执行后的任务状态码。 */
            int newStatus) {
    }

    /** 本动作在源节点或目标节点创建出的新任务（用于撤回时作废）。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record SpawnedTask(
            /** 新生成的任务 ID。 */
            long taskId,
            /** 任务所属节点实例 ID。 */
            long nodeId,
            /** 任务所属节点定义 Key。 */
            String nodeDefKey,
            /** 任务办理人用户 ID。 */
            long assigneeId) {
    }

    /** 本动作写入的变量前后值快照（用于撤回时在未被覆盖的前提下回滚变量）。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record VariableSnapshot(
            /** 变量名 Key。 */
            String key,
            /** 动作执行前的变量旧值（JSON/字符串，不存在时为 null）。 */
            String oldValue,
            /** 动作执行后的变量新值。 */
            String newValue) {
    }

    /** 本动作通过并行网关/扇出派生的分支 Token 快照。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record ForkedTokenSnapshot(
            /** 派生的分支 Token ID。 */
            long tokenId,
            /** 派生 Token 所在节点定义 Key。 */
            String nodeDefKey,
            /** 派生 Token 初始状态。 */
            String tokenState) {
    }

    /** 本动作到达未收敛汇聚网关时记录的半汇聚快照（撤回时移除对应半汇聚到达）。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record JoinArrivalSnapshot(
            /** 汇聚网关节点定义 Key。 */
            String joinNodeKey,
            /** 到达该汇聚网关的分支 Token ID。 */
            long tokenId) {
    }
}
