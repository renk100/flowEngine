/** 模块说明：定义父子流程等待关系的持久化变更，随父流程 ChangeSet 同批落库。 */
package com.workflow.changeset;

import com.workflow.common.enums.SubProcessCompletionCondition;
import com.workflow.common.enums.SubProcessErrorPolicy;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 父子流程关系变更：父流程挂起时每启动一个子流程实例写入一条，状态流转
 * （CREATED → COMPLETED/TERMINATED/FAILED）也通过本记录更新，作为父流程
 * 完成条件判定与崩溃恢复的唯一事实来源。
 *
 * 概念说明：
 * - id 使用子流程实例 ID，保证 WAL 重放幂等（同一条子流程不会重复计数）；
 * - writebackVariables 为子流程完成后需回写父流程的变量名列表；
 * - status 取值：CREATED / COMPLETED / TERMINATED / FAILED。
 */
public record SubProcessRelationChange(
        Long id,
        Long parentInstanceId,
        Long parentTokenId,
        Long parentNodeId,
        String parentNodeDefKey,
        Long childInstanceId,
        Long childProcessDefId,
        int childProcessDefVersion,
        String childProcessKey,
        SubProcessCompletionCondition completionCondition,
        int requiredCount,
        SubProcessErrorPolicy onErrorPolicy,
        List<String> writebackVariables,
        String status,
        LocalDateTime createdAt,
        LocalDateTime completedAt) {

    /** 方法说明：校验关系字段并复制集合，保证变更不可变。 */
    public SubProcessRelationChange {
        if (id == null || id <= 0) {
            throw new IllegalArgumentException("relation id is required");
        }
        if (parentInstanceId == null || parentInstanceId <= 0) {
            throw new IllegalArgumentException("parentInstanceId is required");
        }
        if (parentNodeId == null || parentNodeId <= 0) {
            throw new IllegalArgumentException("parentNodeId is required");
        }
        if (childInstanceId == null || childInstanceId <= 0) {
            throw new IllegalArgumentException("childInstanceId is required");
        }
        if (status == null || status.isBlank()) {
            status = "CREATED";
        }
        completionCondition = completionCondition == null
                ? SubProcessCompletionCondition.ALL : completionCondition;
        onErrorPolicy = onErrorPolicy == null ? SubProcessErrorPolicy.WAIT : onErrorPolicy;
        writebackVariables = List.copyOf(writebackVariables == null ? List.of() : writebackVariables);
    }

    /** 方法说明：创建初始挂起（CREATED）关系，创建时间为当前时刻。 */
    public static SubProcessRelationChange created(
            Long childInstanceId,
            Long parentInstanceId,
            Long parentTokenId,
            Long parentNodeId,
            String parentNodeDefKey,
            Long childProcessDefId,
            int childProcessDefVersion,
            String childProcessKey,
            SubProcessCompletionCondition completionCondition,
            int requiredCount,
            SubProcessErrorPolicy onErrorPolicy,
            List<String> writebackVariables) {
        LocalDateTime now = LocalDateTime.now();
        return new SubProcessRelationChange(
                childInstanceId, parentInstanceId, parentTokenId, parentNodeId, parentNodeDefKey,
                childInstanceId, childProcessDefId, childProcessDefVersion, childProcessKey,
                completionCondition, requiredCount, onErrorPolicy, writebackVariables, "CREATED", now, null);
    }

    /** 方法说明：返回状态已更新为终态的新关系记录（重放幂等：已终态不再重复更新）。 */
    public SubProcessRelationChange terminal(String newStatus, LocalDateTime completedAt) {
        return new SubProcessRelationChange(
                id, parentInstanceId, parentTokenId, parentNodeId, parentNodeDefKey,
                childInstanceId, childProcessDefId, childProcessDefVersion, childProcessKey,
                completionCondition, requiredCount, onErrorPolicy, writebackVariables,
                newStatus, createdAt, completedAt);
    }
}