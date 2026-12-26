/** 模块说明：表单修订指针变更记录（WAL 仅携带 revisionId，不携带大体积表单 JSON）。 */
package com.workflow.changeset;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * 随 {@link ChangeSet} 进入 WAL 的轻量表单指针引用：
 * <ul>
 *   <li>表单正文已在调用线程同步写入 {@code form_data(status='STAGED')}；</li>
 *   <li>{@code MyBatisStorageSink} 异步批量刷盘时将其提升为 {@code COMMITTED} 并推进 {@code form_data_head}；</li>
 *   <li>{@code PendingChangeStore} 在刷盘窗口期覆盖读路径 head 指针，确保读己之写。</li>
 * </ul>
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record FormRevisionChange(
        Long instanceId,
        String tenantId,
        String formKey,
        int formVersion,
        Long revisionId,
        Long previousRevisionId) {
}
