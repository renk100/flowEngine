/** 模块说明：定义流程实例当前活动节点视图。 */
package com.workflow.instance;

import java.time.LocalDateTime;

/** 当前活动节点读模型；一个实例可因并行网关或多实例同时存在多个节点。 */
public record CurrentNodeView(
        Long instanceId,
        Long nodeId,
        String nodeDefKey,
        String status,
        LocalDateTime activatedAt) {
}
