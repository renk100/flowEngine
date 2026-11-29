/** 模块说明：定义派发给监听器的流程事件视图。 */
package com.workflow.event;

import java.util.List;
import java.util.Map;

/**
 * 从 Outbox 批量领取后交给监听器的不可变事件视图。
 *
 * @param id 事件 ID
 * @param instanceId 流程实例 ID
 * @param nodeId 节点 ID，实例级事件可为空
 * @param eventType 事件类型（NODE_STARTED / NODE_COMPLETED / NODE_LEFT / TASKS_CREATED 等）
 * @param subjectIds 事件涉及的 Task 或 Token ID 数组
 * @param payload 事件业务载荷
 * @param triggerLsn 触发事件的 WAL LSN
 */
public record DispatchedEvent(Long id, Long instanceId, Long nodeId, String eventType,
                              List<Long> subjectIds, Map<String, Object> payload, Long triggerLsn) {
}