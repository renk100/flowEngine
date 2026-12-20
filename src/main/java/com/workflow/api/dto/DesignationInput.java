/** 模块说明：定义审批通过时提交的动态指派请求条目 DTO。 */
package com.workflow.api.dto;

import java.util.List;

/**
 * 动态指派输入条目。
 *
 * @param targetNodeKey   被指派的目标节点 key（审批节点或排他/包容网关节点）
 * @param designationType 指派类型：ASSIGNEE / GATEWAY_BRANCH（可选，服务端按规则自动校准）
 * @param values          指派值列表（审批人 ID 字符串数组或目标分支 nodeKey 数组）
 */
public record DesignationInput(
        String targetNodeKey,
        String designationType,
        List<String> values) {

    /** 方法说明：规范化指派值列表，去除空值、首尾空白并去重。 */
    public DesignationInput {
        values = values == null ? List.of() : values.stream()
                .filter(v -> v != null && !v.isBlank())
                .map(String::trim)
                .distinct()
                .toList();
    }
}
