/** 模块说明：定义流程实例状态查询视图。 */
package com.workflow.instance;

/**
 * Lightweight status projection for a workflow instance.
 *
 * 依赖说明：
 * - 用于 `/instances/{id}/status` 轻量接口。
 * - 不携带变量和节点列表，降低状态轮询成本。
 */
public record WorkflowStatusView(Long instanceId, String status, Long rootTokenId) {
}
