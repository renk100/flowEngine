/** 模块说明：流程引擎源码文件 ConfirmResult.java。 */
package com.workflow.api.dto;

/** 控制面确认结果；confirmed 表示命令已被接收，不等同于历史表已完成刷盘。 */
public record ConfirmResult(boolean confirmed, Long instanceId, Long nodeId) {
}
