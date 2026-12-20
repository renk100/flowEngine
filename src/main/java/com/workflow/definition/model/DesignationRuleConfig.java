/** 模块说明：定义审批节点的单条动态指派规则配置模型。 */
package com.workflow.definition.model;

import com.workflow.common.enums.DesignationType;

import java.util.List;

/**
 * 单条动态指派规则（绑定在源审批节点上，指向后续某个审批节点或网关节点）。
 *
 * @param targetNodeKey        被指派的后续节点 key
 * @param type                 指派类型（ASSIGNEE / GATEWAY_BRANCH）
 * @param required             是否必填
 * @param multiple             是否允许多选（排他网关强制为 false）
 * @param candidateAssigneeIds 审批人指派时手工维护的候选人 ID 白名单；空表示不限制
 * @param useTargetNodeAssignees 是否把目标审批节点配置的审批人并入候选范围
 */
public record DesignationRuleConfig(
        String targetNodeKey,
        DesignationType type,
        boolean required,
        boolean multiple,
        List<Long> candidateAssigneeIds,
        boolean useTargetNodeAssignees) {

    /** 方法说明：规范化目标节点 Key 与指派类型，并清洗候选人 ID 列表。 */
    public DesignationRuleConfig {
        targetNodeKey = (targetNodeKey == null || targetNodeKey.isBlank()) ? null : targetNodeKey.trim();
        type = type == null ? DesignationType.ASSIGNEE : type;
        candidateAssigneeIds = candidateAssigneeIds == null ? List.of()
                : candidateAssigneeIds.stream()
                .filter(id -> id != null && id > 0)
                .distinct()
                .toList();
    }

    /** 兼容历史定义：旧版只有手工候选人，缺省不引用目标节点审批人。 */
    public DesignationRuleConfig(String targetNodeKey, DesignationType type, boolean required,
                                 boolean multiple, List<Long> candidateAssigneeIds) {
        this(targetNodeKey, type, required, multiple, candidateAssigneeIds, false);
    }
}
