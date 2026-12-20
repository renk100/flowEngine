/** 模块说明：记录已有在途任务与新派生委托配对任务的双向互斥关联变更。 */
package com.workflow.changeset;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * 任务互斥配对链接变更（随 ChangeSet 进入 WAL，异步落库至 task_instance.delegation_peer_task_id）。
 *
 * @param taskId 已有在途任务 ID
 * @param peerTaskId 新派生的配对委托任务 ID
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record TaskPeerLinkChange(Long taskId, Long peerTaskId) {
}
