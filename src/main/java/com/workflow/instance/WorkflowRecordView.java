/** 模块说明：定义流程实例流转记录视图。 */
package com.workflow.instance;

import java.time.LocalDateTime;

/**
 * Read model for workflow transition history.
 *
 * 依赖说明：
 * - 记录 from/to 节点、转移类型和触发 LSN。
 * - START 记录 fromNodeDefKey 为空。
 */
public record WorkflowRecordView(
        Long recordId,
        Long instanceId,
        String fromNodeDefKey,
        String toNodeDefKey,
        String transitionType,
        Long triggerLsn,
        LocalDateTime occurredAt) {
}
