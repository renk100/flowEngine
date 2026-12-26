/** 模块说明：控制面命令确认结果 DTO（附加 USED_ONLY 模式下被忽略的变量键清单）。 */
package com.workflow.api.dto;

import java.util.List;

/** 控制面确认结果；confirmed 表示命令已被接收，不等同于历史表已完成刷盘。 */
public record ConfirmResult(boolean confirmed, Long instanceId, Long nodeId, List<String> ignoredVariableKeys) {

    /** 兼容 3 参构造器（无忽略变量）。 */
    public ConfirmResult(boolean confirmed, Long instanceId, Long nodeId) {
        this(confirmed, instanceId, nodeId, List.of());
    }

    public ConfirmResult {
        ignoredVariableKeys = List.copyOf(ignoredVariableKeys == null ? List.of() : ignoredVariableKeys);
    }
}
