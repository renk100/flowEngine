/** 模块说明：定义流程启动或动作产生的节点流转记录变更。 */
package com.workflow.changeset;

import java.time.LocalDateTime;

/** node_transition_log 控制面记录。 */
public record TransitionLogChange(Long recordId, Long instanceId, String fromNodeDefKey,
                                  String toNodeDefKey, String transitionType,
                                  LocalDateTime occurredAt) {
}
