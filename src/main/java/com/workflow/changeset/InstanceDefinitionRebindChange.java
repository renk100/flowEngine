/** 模块说明：记录实例定义版本重绑定与待补充升级变量清单的 WAL 变更事件。 */
package com.workflow.changeset;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

/**
 * 随 {@link ChangeSet} 原子写入 WAL 并批量落库到 {@code process_instance}。
 * 既用于 v1→v2 正式升级重绑定，也用于在后续审批填补变量后同步缩减 {@code pendingBackfillVars}。
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record InstanceDefinitionRebindChange(
        Long instanceId,
        Long oldProcessDefId,
        int oldVersion,
        Long newProcessDefId,
        int newVersion,
        List<String> pendingBackfillVars) {

    public InstanceDefinitionRebindChange {
        pendingBackfillVars = pendingBackfillVars == null ? List.of() : List.copyOf(pendingBackfillVars);
    }
}
