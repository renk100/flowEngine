/** 模块说明：把子流程完成回调事件转换为父流程恢复命令的监听器。 */
package com.workflow.event;

import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.resolver.CommandResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import com.workflow.runtime.subprocess.SubProcessCoordinator;


/**
 * 子流程完成监听器：消费 SUB_PROCESS_COMPLETED 事件（随子流程终态 ChangeSet 同批落库
 * 到事件 Outbox），把恢复命令投递给父流程分片 Worker。
 *
 * 概念说明：
 * - 事件 Outbox 是持久化的事实来源，重启后未派发事件会被重新领取，恢复不丢；
 * - 重复回调天然幂等：父流程已离开子流程节点时协调器只记录子流程终态不再移动，
 *   关系终态更新使用"非终态才更新"的 CAS 语义；
 * - 本监听器只做事件→命令的转换，不在派发线程做任何持久化。
 */
public class SubProcessCompletionListener implements EventListener {
    private static final Logger log = LoggerFactory.getLogger(SubProcessCompletionListener.class);
    private final CommandResolver commandResolver;
    private final SubProcessRelationMapper relationMapper;

    /** 方法说明：注入命令解析器与关系 Mapper，创建子流程完成监听器。 */
    public SubProcessCompletionListener(CommandResolver commandResolver, SubProcessRelationMapper relationMapper) {
        this.commandResolver = commandResolver;
        this.relationMapper = relationMapper;
    }

    @Override
    /** 方法说明：批量消费子流程完成事件，逐个构造父流程恢复命令并提交解析器。 */
    public void onEvents(List<DispatchedEvent> events) {
        for (DispatchedEvent event : events) {
            if (!SubProcessCoordinator.EVENT_SUB_PROCESS_COMPLETED
                    .equals(event.eventType())) {
                continue;
            }
            try {
                submitResume(event);
            } catch (RuntimeException error) {
                // 单条失败不拖垮整批；事件已领取，重复投递由父流程侧幂等收敛。
                // 记录完整堆栈便于定位（如权限/路由/定义缺失），否则事件停在 SENT 无法诊断。
                log.error("子流程完成事件转恢复命令失败 eventId={} payload={}",
                        event.id(), event.payload(), error);
            }
        }
    }

    /** 方法说明：从事件载荷构造父流程恢复命令并提交（实例/节点路由齐全，按父实例分片）。 */
    private void submitResume(DispatchedEvent event) {
        // 事件载荷必须包含父实例、父节点与子实例 ID，否则记录告警并跳过
        Object parentInstanceId = event.payload().get("parentInstanceId");
        Object parentNodeId = event.payload().get("parentNodeId");
        Object childInstanceId = event.payload().get("childInstanceId");
        Object childStatus = event.payload().get("childStatus");
        if (!(parentInstanceId instanceof Number parentId)
                || !(parentNodeId instanceof Number nodeId)
                || !(childInstanceId instanceof Number childId)) {
            log.warn("子流程完成事件载荷缺失，跳过 eventId={} payload={}", event.id(), event.payload());
            return;
        }
        Command resume = new Command();
        resume.setAction(ActionType.SUB_PROCESS_RESUME);
        resume.setInstanceId(parentId.longValue());
        resume.setNodeId(nodeId.longValue());
        resume.setCommandId("sub-resume-" + childId.longValue() + "-" + event.id());
        Object rawTenant = event.payload().get("tenantId");
        String tenantId = (rawTenant != null && !String.valueOf(rawTenant).isBlank())
                ? String.valueOf(rawTenant)
                : com.workflow.tenant.TenantContext.LEGACY_TENANT;
        try (com.workflow.tenant.TenantContext.Scope ignored =
                     com.workflow.tenant.TenantContext.open(tenantId)) {
            // 父流程等待 Token 的 Token ID：命中 L1 缓存可零 DB 读；缺失时按节点匹配兜底
            if (relationMapper != null) {
                var relation = relationMapper.findByChildInstance(childId.longValue());
                if (relation != null) {
                    resume.setTokenId(relation.getParentTokenId());
                }
            }
            resume.getExtra().put(SubProcessCoordinator.EXTRA_CHILD_INSTANCE_ID,
                    childId.longValue());
            resume.getExtra().put(SubProcessCoordinator.EXTRA_CHILD_STATUS,
                    childStatus == null ? "COMPLETED" : String.valueOf(childStatus));
            resume.getExtra().put(SubProcessCoordinator.EXTRA_CHILD_TRIGGER_LSN, event.triggerLsn());
            // 退回/跳转到主流程：事件携带父目标节点，恢复命令透传（父 Token 直接移动到该节点）
            Object parentTarget = event.payload().get(
                    SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET);
            if (parentTarget != null && !String.valueOf(parentTarget).isBlank()) {
                resume.getExtra().put(
                        SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET,
                        String.valueOf(parentTarget));
            }
            commandResolver.resolve(resume);
        }
        log.debug("子流程完成事件已转为恢复命令 eventId={} childInstanceId={} parentInstanceId={} tenantId={}",
                event.id(), childId.longValue(), parentId.longValue(), tenantId);
    }
}