/** 模块说明：流程引擎源码文件 TaskStatusChange.java。 */
package com.workflow.changeset;

/**
 * Optimistic-lock task status mutation.
 *
 * @param taskId 被更新的任务
 * @param oldStatus 生成变更时的旧状态编码
 * @param newStatus 目标状态编码
 * @param expectedVersion 任务版本 CAS 期望值
 */
public record TaskStatusChange(Long taskId, Integer oldStatus, Integer newStatus, Long expectedVersion) {
}
