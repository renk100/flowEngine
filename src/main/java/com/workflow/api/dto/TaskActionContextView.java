/** 模块说明：定义任务动作上下文响应 DTO，驱动前端动态渲染退回区域、退回开始节点专属面板与动态指派弹框。 */
package com.workflow.api.dto;

import java.util.List;

/**
 * 任务操作上下文视图（由 {@code GET /api/v1/tasks/{taskId}/action-context} 返回）。
 */
public record TaskActionContextView(
        Long taskId,
        Long instanceId,
        String nodeDefKey,
        String nodeType,
        boolean isStartReturnTask,
        String startReturnMode,
        String startReturnFromNodeKey,
        String startReturnFromNodeName,
        ReturnPolicyView returnPolicy,
        List<ReturnTargetOption> allowedReturnTargets,
        String designationTriggerMode,
        boolean willCompleteNodeOnApprove,
        List<DesignationRuleView> designationRules) {

    public record ReturnPolicyView(
            String mode,
            String fixedTargetNodeKey,
            String fixedTargetNodeName,
            String assigneeMode) {
    }

    public record ReturnTargetOption(
            String nodeKey,
            String nodeName,
            String nodeType,
            boolean isStartNode) {
    }

    public record GatewayBranchOption(
            String targetNodeKey,
            String targetNodeName,
            String condition) {
    }

    public record DesignationRuleView(
            String targetNodeKey,
            String targetNodeName,
            String designationType,
            boolean required,
            boolean multiple,
            List<Long> candidateAssigneeIds,
            boolean useTargetNodeAssignees,
            boolean candidateRestricted,
            List<GatewayBranchOption> gatewayBranches,
            List<String> currentValues) {
    }
}
