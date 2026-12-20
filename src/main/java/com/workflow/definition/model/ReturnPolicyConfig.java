/** 模块说明：定义审批节点的退回策略配置模型。 */
package com.workflow.definition.model;

import com.workflow.common.enums.ReturnAssigneeMode;
import com.workflow.common.enums.ReturnMode;

import java.util.List;

/**
 * 节点级退回策略配置。
 *
 * @param mode                  退回流向策略（默认 SEQUENTIAL）
 * @param fixedTargetNodeKey    固定退回目标节点 key；非空表示不允许用户手动选其他目标
 * @param allowedTargetNodeKeys 手动选择时的可选白名单；空表示不额外限制（仍仅限历史已流转节点+开始节点）
 * @param assigneeMode          退回目标节点的审批人来源策略（默认 CONFIGURED_ASSIGNEES）
 */
public record ReturnPolicyConfig(
        ReturnMode mode,
        String fixedTargetNodeKey,
        List<String> allowedTargetNodeKeys,
        ReturnAssigneeMode assigneeMode) {

    /** 方法说明：规范化退回模式、固定目标、白名单与审批人来源策略。 */
    public ReturnPolicyConfig {
        mode = mode == null ? ReturnMode.SEQUENTIAL : mode;
        fixedTargetNodeKey = (fixedTargetNodeKey == null || fixedTargetNodeKey.isBlank())
                ? null : fixedTargetNodeKey.trim();
        allowedTargetNodeKeys = allowedTargetNodeKeys == null ? List.of()
                : allowedTargetNodeKeys.stream()
                .filter(k -> k != null && !k.isBlank())
                .map(String::trim)
                .distinct()
                .toList();
        assigneeMode = assigneeMode == null ? ReturnAssigneeMode.CONFIGURED_ASSIGNEES : assigneeMode;
    }

    /** 默认退回策略：顺序执行、允许手动选择历史节点+开始节点、使用目标节点配置审批人。 */
    public static ReturnPolicyConfig defaultPolicy() {
        return new ReturnPolicyConfig(ReturnMode.SEQUENTIAL, null, List.of(), ReturnAssigneeMode.CONFIGURED_ASSIGNEES);
    }

    /** 方法说明：判断是否配置了固定退回目标节点。 */
    public boolean hasFixedTarget() {
        return fixedTargetNodeKey != null && !fixedTargetNodeKey.isBlank();
    }
}
