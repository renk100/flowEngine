/** 模块说明：定义流程启动时当前节点索引变更，随同一启动 WAL 落库。 */
package com.workflow.changeset;

import java.time.LocalDateTime;

/** current_nodes 控制面记录。 */
public record CurrentNodeChange(Long instanceId, Long nodeId, String nodeDefKey,
                                String status, LocalDateTime activatedAt) {
}
