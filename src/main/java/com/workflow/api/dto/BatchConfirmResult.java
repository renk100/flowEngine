/** 模块说明：批量审批通过/驳回汇总结果 DTO。 */
package com.workflow.api.dto;

import java.util.List;

/**
 * 批量审批执行结果汇总。
 */
public record BatchConfirmResult(
        String action,
        int total,
        int succeeded,
        int failed,
        List<BatchTaskItemResult> results) {
}
