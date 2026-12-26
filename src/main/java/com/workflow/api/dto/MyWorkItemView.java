/** 模块说明：用户端统一工作项视图（兼容待办、已办、我发起的及预留抄送 CC）。 */
package com.workflow.api.dto;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 统一个人工作项契约：{@code category=TODO|DONE|INITIATED|CC}。
 * 一期 CC 返回空列表，二期接入 {@code user_cc_item} 时无需修改接口形态。
 */
public record MyWorkItemView(
        String kind,
        Long id,
        Long taskId,
        Long instanceId,
        Long processDefId,
        String processDefKey,
        String processDefName,
        Integer definitionVersion,
        String title,
        String nodeDefKey,
        String nodeName,
        Integer taskStatus,
        String instanceStatus,
        boolean read,
        LocalDateTime readAt,
        Boolean delegated,
        Long delegatedFromUserId,
        Boolean lockedByExclusiveDelegation,
        Long startedBy,
        List<String> currentNodes,
        LocalDateTime createdAt,
        LocalDateTime finishedAt) {

    /** 方法说明：由个人任务视图映射为统一工作项。 */
    public static MyWorkItemView fromTask(String kind, MyTaskView t) {
        String displayTitle = (t.summaryTitle() != null && !t.summaryTitle().isBlank())
                ? t.summaryTitle()
                : (t.processDefName() != null && !t.processDefName().isBlank() ? t.processDefName() : ("流程 #" + t.processDefId()));
        return new MyWorkItemView(
                kind, t.id(), t.id(), t.instanceId(), t.processDefId(), t.processDefKey(), t.processDefName(),
                t.definitionVersion(), displayTitle, t.nodeDefKey(), t.nodeName(), t.status(),
                t.instanceStatus(), t.read(), t.readAt(), t.delegated(), t.delegatedFromUserId(),
                t.lockedByExclusiveDelegation(), t.startedBy(),
                t.nodeName() != null ? List.of(t.nodeName()) : (t.nodeDefKey() != null ? List.of(t.nodeDefKey()) : List.of()),
                t.createdAt(), t.finishedAt());
    }
}
