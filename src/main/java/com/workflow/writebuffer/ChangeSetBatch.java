/** 模块说明：把多个 ChangeSet 的可批量业务变更聚合为一次刷盘批次。 */
package com.workflow.writebuffer;

import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.ScheduledJobChange;
import com.workflow.changeset.TaskRelationChange;

import java.util.ArrayList;
import java.util.List;

/**
 * WriteBuffer 的批次视图。控制面仍保留 ChangeSet 顺序，业务实体则跨 ChangeSet 聚合，
 * 以减少 MyBatis 调用次数；每条记录保留 instanceId/LSN，避免聚合后丢失幂等上下文。
 */
public final class ChangeSetBatch {
    private final List<ChangeSet> changeSets;
    private final List<TaskMutation> newTasks;
    private final List<AuditMutation> audits;
    private final List<VariableMutation> variables;
    private final List<ScheduledJobMutation> scheduledJobs;
    private final List<EventMutation> events;
    private final List<RelationMutation> relations;

    /** 方法说明：按输入顺序把多个 ChangeSet 的业务实体聚合为批次变更列表。 */
    private ChangeSetBatch(List<ChangeSet> changeSets) {
        this.changeSets = List.copyOf(changeSets);
        List<TaskMutation> taskList = new ArrayList<>();
        List<AuditMutation> auditList = new ArrayList<>();
        List<VariableMutation> variableList = new ArrayList<>();
        List<ScheduledJobMutation> jobList = new ArrayList<>();
        List<EventMutation> eventList = new ArrayList<>();
        List<RelationMutation> relationList = new ArrayList<>();
        for (ChangeSet changeSet : changeSets) {
            for (NewTask item : changeSet.getNewTasks()) {
                taskList.add(new TaskMutation(changeSet, item));
            }
            for (AuditEntry item : changeSet.getAuditEntries()) {
                auditList.add(new AuditMutation(changeSet, item));
            }
            for (FormVariableChange item : changeSet.getFormVarChanges().values()) {
                variableList.add(new VariableMutation(changeSet, item));
            }
            for (ScheduledJobChange item : changeSet.getScheduledJobChanges()) {
                jobList.add(new ScheduledJobMutation(changeSet, item));
            }
            for (EventChange item : changeSet.getEventChanges()) {
                eventList.add(new EventMutation(changeSet, item));
            }
            for (TaskRelationChange item : changeSet.getTaskRelationChanges()) {
                relationList.add(new RelationMutation(changeSet, item));
            }
        }
        this.newTasks = List.copyOf(taskList);
        this.audits = List.copyOf(auditList);
        this.variables = List.copyOf(variableList);
        this.scheduledJobs = List.copyOf(jobList);
        this.events = List.copyOf(eventList);
        this.relations = List.copyOf(relationList);
    }

    /** 方法说明：创建跨 ChangeSet 的批次视图，保留输入顺序且拒绝空批次。 */
    public static ChangeSetBatch collect(List<ChangeSet> changeSets) {
        if (changeSets == null || changeSets.isEmpty()) {
            throw new IllegalArgumentException("changeSets must not be empty");
        }
        return new ChangeSetBatch(changeSets);
    }

    /** 方法说明：返回需要按原顺序应用控制面变更的 ChangeSet。 */
    public List<ChangeSet> changeSets() { return changeSets; }
    /** 方法说明：返回跨 ChangeSet 聚合后的新任务。 */
    public List<TaskMutation> newTasks() { return newTasks; }
    /** 方法说明：返回跨 ChangeSet 聚合后的审计记录。 */
    public List<AuditMutation> audits() { return audits; }
    /** 方法说明：返回跨 ChangeSet 聚合后的变量变更。 */
    public List<VariableMutation> variables() { return variables; }
    /** 方法说明：返回跨 ChangeSet 聚合后的调度任务。 */
    public List<ScheduledJobMutation> scheduledJobs() { return scheduledJobs; }
    /** 方法说明：返回跨 ChangeSet 聚合后的 Outbox 事件。 */
    public List<EventMutation> events() { return events; }
    /** 方法说明：返回跨 ChangeSet 聚合后的加签/转办关系。 */
    public List<RelationMutation> relations() { return relations; }

    /** 带实例与 LSN 上下文的新任务变更。 */
    public record TaskMutation(ChangeSet changeSet, NewTask value) {}
    /** 带实例与 LSN 上下文的审计变更。 */
    public record AuditMutation(ChangeSet changeSet, AuditEntry value) {}
    /** 带实例上下文的变量变更。 */
    public record VariableMutation(ChangeSet changeSet, FormVariableChange value) {}
    /** 带 LSN 上下文的调度变更。 */
    public record ScheduledJobMutation(ChangeSet changeSet, ScheduledJobChange value) {}
    /** 带 LSN 上下文的事件变更。 */
    public record EventMutation(ChangeSet changeSet, EventChange value) {}
    /** 带实例和节点上下文的任务关系变更。 */
    public record RelationMutation(ChangeSet changeSet, TaskRelationChange value) {}
}
