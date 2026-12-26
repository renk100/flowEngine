/** 模块说明：流程定义级表单绑定配置（发起表单、摘要标题模板与默认审批布局）。 */
package com.workflow.definition.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * 流程定义绑定的表单元数据：
 * <ul>
 *   <li>{@code startFormKey} / {@code startFormVersion}：发起申请与默认审批表单（发布时可自动锁定最新已发布版本）；</li>
 *   <li>{@code titleTemplate}：如 {@code {{applicant}} 的请假申请 ({{days}}天)}，发起时渲染进 {@code process_instance.summary_title}；</li>
 *   <li>{@code approvalLayout}：默认审批页布局（{@code SPLIT} 左右分栏 / {@code STACK} 上下分栏）。</li>
 * </ul>
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ProcessFormBinding(
        String startFormKey,
        Integer startFormVersion,
        String titleTemplate,
        String approvalLayout) {

    private static final ProcessFormBinding EMPTY = new ProcessFormBinding(null, null, null, "SPLIT");

    public ProcessFormBinding {
        startFormKey = (startFormKey == null || startFormKey.isBlank()) ? null : startFormKey.trim();
        titleTemplate = (titleTemplate == null || titleTemplate.isBlank()) ? null : titleTemplate.trim();
        if (approvalLayout == null || approvalLayout.isBlank()) {
            approvalLayout = "SPLIT";
        } else {
            String upper = approvalLayout.trim().toUpperCase(java.util.Locale.ROOT);
            approvalLayout = "STACK".equals(upper) ? "STACK" : "SPLIT";
        }
    }

    public static ProcessFormBinding empty() {
        return EMPTY;
    }

    public boolean isBound() {
        return startFormKey != null;
    }
}
