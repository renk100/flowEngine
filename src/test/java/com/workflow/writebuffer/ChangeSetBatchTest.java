/** 模块说明：验证跨 ChangeSet 聚合不会丢失实例和 LSN 上下文。 */
package com.workflow.writebuffer;

import com.workflow.changeset.ActionRecallRecord;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.CurrentNodeChange;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.ForkGroupChange;
import com.workflow.changeset.ForkGroupRemoval;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.changeset.JoinArrivalChange;
import com.workflow.changeset.JoinArrivalRemoval;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.changeset.SubProcessRelationChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.SubProcessCompletionCondition;
import com.workflow.common.enums.SubProcessErrorPolicy;
import com.workflow.persistence.entity.ActionRecallRecordEntity;
import com.workflow.persistence.entity.EventOutboxEntity;
import com.workflow.persistence.entity.FormVariableEntity;
import com.workflow.persistence.entity.ForkGroupEntity;
import com.workflow.persistence.entity.JoinArrivalEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.persistence.mapper.ActionRecallRecordMapper;
import com.workflow.persistence.mapper.EventOutboxMapper;
import com.workflow.persistence.mapper.FormVariableMapper;
import com.workflow.persistence.mapper.ForkGroupMapper;
import com.workflow.persistence.mapper.JoinArrivalMapper;
import com.workflow.persistence.mapper.NodeAggregateMapper;
import com.workflow.persistence.mapper.PendingChangeMapper;
import com.workflow.persistence.mapper.ShardFlushOffsetMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import tools.jackson.databind.ObjectMapper;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChangeSetBatchTest {
    @Test
    /** 方法说明：验证多个 ChangeSet 的任务和事件能聚合为一个批次视图。 */
    void collectsBusinessMutationsAcrossChangeSets() {
        ChangeSet first = new ChangeSet();
        first.setInstanceId(1L);
        first.setLsn(10L);
        first.getNewTasks().add(new NewTask(101L, 11L, 9001L));
        first.addEventChange(new EventChange("TASKS_CREATED", 1L, 11L, List.of(101L), Map.of()));
        ChangeSet second = new ChangeSet();
        second.setInstanceId(2L);
        second.setLsn(11L);
        second.getNewTasks().add(new NewTask(102L, 12L, 9002L));
        second.addEventChange(new EventChange("TASKS_CREATED", 2L, 12L, List.of(102L), Map.of()));

        ChangeSetBatch batch = ChangeSetBatch.collect(List.of(first, second));

        assertEquals(2, batch.newTasks().size());
        assertEquals(2, batch.events().size());
        assertEquals(10L, batch.events().getFirst().changeSet().getLsn());
        assertEquals(2L, batch.newTasks().getLast().changeSet().getInstanceId());
    }

    @Test
    /** 方法说明：同一实例同一变量的连续版本必须按顺序单条应用，不能进入跨 ChangeSet 多行 SQL。 */
    void preservesVersionOrderForRepeatedVariableMutations() {
        TransactionTemplate transactionTemplate = new ImmediateTransactionTemplate();
        List<FormVariableEntity> upserts = new ArrayList<>();
        List<List<FormVariableEntity>> batches = new ArrayList<>();
        FormVariableMapper variableMapper = recordingFormVariableMapper(upserts, batches);
        PendingChangeMapper pendingMapper = recordingMapper(PendingChangeMapper.class);
        ShardFlushOffsetMapper offsetMapper = recordingMapper(ShardFlushOffsetMapper.class);

        MyBatisStorageSink sink = new MyBatisStorageSink(
                transactionTemplate, null, null, null, variableMapper, pendingMapper,
                offsetMapper, null, null, null);

        ChangeSet first = variableChangeSet(10L, 0L, "one");
        ChangeSet second = variableChangeSet(11L, 1L, "two");

        sink.write(0, List.of(first, second));

        assertEquals(List.of(1L, 2L), upserts.stream().map(FormVariableEntity::getVersion).toList());
        assertEquals(List.of("one", "two"), upserts.stream().map(FormVariableEntity::getVarValue).toList());
        assertEquals(0, batches.size());
    }

    @Test
    /** 方法说明：无主键冲突的变量仍必须走真正的多行 Mapper 批量，避免修复顺序后吞吐回退。 */
    void keepsIndependentVariablesOnTrueBatchPath() {
        TransactionTemplate transactionTemplate = new ImmediateTransactionTemplate();
        List<FormVariableEntity> upserts = new ArrayList<>();
        List<List<FormVariableEntity>> batches = new ArrayList<>();
        FormVariableMapper variableMapper = recordingFormVariableMapper(upserts, batches);
        PendingChangeMapper pendingMapper = recordingMapper(PendingChangeMapper.class);
        ShardFlushOffsetMapper offsetMapper = recordingMapper(ShardFlushOffsetMapper.class);

        MyBatisStorageSink sink = new MyBatisStorageSink(
                transactionTemplate, null, null, null, variableMapper, pendingMapper,
                offsetMapper, null, null, null);

        ChangeSet first = variableChangeSet(20L, 0L, "one");
        ChangeSet second = new ChangeSet();
        second.setInstanceId(99L);
        second.setLsn(21L);
        second.addFormVariableChange(new FormVariableChange("other", null, "two", 0L));

        sink.write(0, List.of(first, second));

        assertEquals(0, upserts.size());
        assertEquals(1, batches.size());
        assertEquals(List.of("score", "other"), batches.getFirst().stream()
                .map(FormVariableEntity::getVarKey).toList());
    }

    @Test
    /** 方法说明：多个 ChangeSet 的事件只在 Outbox Mapper 边界执行一次真实批量写入。 */
    void writesEventsThroughOneTrueOutboxBatch() {
        TransactionTemplate transactionTemplate = new ImmediateTransactionTemplate();
        List<List<EventOutboxEntity>> batches = new ArrayList<>();
        EventOutboxMapper eventMapper = recordingEventOutboxMapper(batches);
        PendingChangeMapper pendingMapper = recordingMapper(PendingChangeMapper.class);
        ShardFlushOffsetMapper offsetMapper = recordingMapper(ShardFlushOffsetMapper.class);
        MyBatisStorageSink sink = new MyBatisStorageSink(
                transactionTemplate, null, null, null, null, pendingMapper,
                offsetMapper, null, null, null, null, null, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build(), eventMapper, null);

        sink.write(0, List.of(
                eventChangeSet(30L, 1L), eventChangeSet(31L, 2L), eventChangeSet(32L, 3L)));

        assertEquals(1, batches.size());
        assertEquals(List.of((30L << 8), (31L << 8) ^ 1L, (32L << 8) ^ 2L),
                batches.getFirst().stream().map(EventOutboxEntity::getId).toList());
    }

    @Test
    /** 方法说明：同一 forkTokenId 的多次配额变更只保留最后动作，收敛删除优先于无意义 upsert。 */
    void appliesLatestForkGroupMutationPerToken() {
        TransactionTemplate transactionTemplate = new ImmediateTransactionTemplate();
        PendingChangeMapper pendingMapper = recordingMapper(PendingChangeMapper.class);
        ShardFlushOffsetMapper offsetMapper = recordingMapper(ShardFlushOffsetMapper.class);
        List<ForkGroupEntity> upserts = new ArrayList<>();
        List<Long> deletes = new ArrayList<>();
        MyBatisStorageSink sink = new MyBatisStorageSink(
                transactionTemplate, null, null, null, null, pendingMapper,
                offsetMapper, null, null, null);
        sink.setForkGroupMapper(recordingForkGroupMapper(upserts, deletes));

        ChangeSet fork = forkGroupChangeSet(10L, 1001L, 3, 0);
        ChangeSet drop = forkGroupChangeSet(11L, 1001L, 3, 1);
        ChangeSet converge = new ChangeSet();
        converge.setInstanceId(1L);
        converge.setLsn(12L);
        converge.addForkGroupRemoval(new ForkGroupRemoval(1L, 1001L));
        ChangeSet stillActive = forkGroupChangeSet(13L, 2002L, 2, 0);

        sink.write(0, List.of(fork, drop, converge, stillActive));

        // 1001 已收敛：不写 upsert，只删除；2002 仍在途：保留一次 upsert
        assertEquals(List.of(2002L), upserts.stream().map(ForkGroupEntity::getForkTokenId).toList());
        assertEquals(List.of(1001L), deletes);
    }

    @Test
    /** 方法说明：多个启动 ChangeSet 的实例、当前节点和流转日志分别只调用一次真实批量 Mapper。 */
    void writesControlPlaneThroughTrueBatchMappers() {
        TransactionTemplate transactionTemplate = new ImmediateTransactionTemplate();
        List<Integer> instanceBatchSizes = new ArrayList<>();
        List<Integer> nodeBatchSizes = new ArrayList<>();
        List<Integer> transitionBatchSizes = new ArrayList<>();
        WorkflowInstanceMapper workflowMapper = recordingWorkflowMapper(
                instanceBatchSizes, nodeBatchSizes, transitionBatchSizes);
        PendingChangeMapper pendingMapper = recordingMapper(PendingChangeMapper.class);
        ShardFlushOffsetMapper offsetMapper = recordingMapper(ShardFlushOffsetMapper.class);
        MyBatisStorageSink sink = new MyBatisStorageSink(
                transactionTemplate, null, null, null, null, pendingMapper,
                offsetMapper, null, null, null, null, workflowMapper,
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build(), null, null, null);

        sink.write(0, List.of(controlPlaneChangeSet(40L), controlPlaneChangeSet(41L)));

        assertEquals(List.of(2), instanceBatchSizes);
        assertEquals(List.of(2), nodeBatchSizes);
        assertEquals(List.of(2), transitionBatchSizes);
    }

    @Test
    /** 方法说明：不同 instanceId 携带同一 businessKey 落库时必须先于子表抛出乐观锁冲突，防止产生孤儿记录；同实例重放须放行。 */
    void rejectsDuplicateBusinessKeyOwnedByDifferentInstanceBeforeWritingChildTables() {
        TransactionTemplate transactionTemplate = new ImmediateTransactionTemplate();
        List<Integer> nodeBatchSizes = new ArrayList<>();
        List<Integer> transitionBatchSizes = new ArrayList<>();

        ProcessInstanceEntity winner = new ProcessInstanceEntity();
        winner.setId(40L);
        winner.setBusinessKey("DUP-BIZ-001");

        WorkflowInstanceMapper mapperWithConflict = (WorkflowInstanceMapper) Proxy.newProxyInstance(
                WorkflowInstanceMapper.class.getClassLoader(), new Class<?>[]{WorkflowInstanceMapper.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "batchInsertCurrentNodes" -> nodeBatchSizes.add(((List<?>) args[0]).size());
                        case "batchInsertTransitionLogs" -> transitionBatchSizes.add(((List<?>) args[0]).size());
                        case "findInstancesByBusinessKeys" -> {
                            return List.of(winner);
                        }
                        default -> { }
                    }
                    return defaultValue(method.getReturnType());
                });

        MyBatisStorageSink sink = new MyBatisStorageSink(
                transactionTemplate, null, null, null, null, recordingMapper(PendingChangeMapper.class),
                recordingMapper(ShardFlushOffsetMapper.class), null, null, null, null, mapperWithConflict,
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build(), null, null, null);

        // 1) 不同 instanceId=41L 携带已被 40L 占用的 businessKey -> 抛出 OptimisticConflictException 且子表未写入
        assertThrows(MyBatisStorageSink.OptimisticConflictException.class,
                () -> sink.write(0, List.of(controlPlaneChangeSetWithBusinessKey(41L, "DUP-BIZ-001"))));
        assertTrue(nodeBatchSizes.isEmpty(), "冲突回滚时不得继续写入 current_nodes");
        assertTrue(transitionBatchSizes.isEmpty(), "冲突回滚时不得继续写入 node_transition_log");

        // 2) 同批次内两个不同 instanceId 携带同一 businessKey -> 在调用 Mapper 之前直接拦截
        assertThrows(MyBatisStorageSink.OptimisticConflictException.class,
                () -> sink.write(0, List.of(
                        controlPlaneChangeSetWithBusinessKey(50L, "SAME-BATCH-DUP"),
                        controlPlaneChangeSetWithBusinessKey(51L, "SAME-BATCH-DUP"))));

        // 3) 同一 instanceId=40L WAL 重放同一 businessKey -> 正常放行不报错
        sink.write(0, List.of(controlPlaneChangeSetWithBusinessKey(40L, "DUP-BIZ-001")));
        assertEquals(List.of(1), nodeBatchSizes);
        assertEquals(List.of(1), transitionBatchSizes);
    }

    /** 方法说明：构造单个网关 fork 组配额变更，避免测试掺入无关持久化行为。 */
    private static ChangeSet forkGroupChangeSet(long lsn, long forkTokenId, int expected, int dropped) {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(1L);
        changeSet.setLsn(lsn);
        changeSet.addForkGroupChange(new ForkGroupChange(1L, forkTokenId, expected, dropped));
        return changeSet;
    }

    /** 方法说明：构造仅含启动、当前节点与流转日志的控制面变更集。 */
    private static ChangeSet controlPlaneChangeSet(long instanceId) {
        return controlPlaneChangeSetWithBusinessKey(instanceId, null);
    }

    /** 方法说明：构造携带指定业务键的控制面变更集。 */
    private static ChangeSet controlPlaneChangeSetWithBusinessKey(long instanceId, String businessKey) {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        changeSet.setLsn(instanceId);
        LocalDateTime now = LocalDateTime.now();
        changeSet.setInstanceStartChange(new InstanceStartChange(
                instanceId, 900L, 1, 88L, "RUNNING", Map.of(), now,
                instanceId + 1000L, null, null, 0, businessKey));
        changeSet.setCurrentNodeChange(new CurrentNodeChange(
                instanceId, instanceId + 2000L, "approve", "ACTIVE", now));
        changeSet.addTransitionLogChange(new TransitionLogChange(
                instanceId + 3000L, instanceId, null, "approve", "START", now));
        return changeSet;
    }

    /** 方法说明：让 Sink 在测试中同步执行事务回调，不依赖 Spring 容器或字节码代理。 */
    private static final class ImmediateTransactionTemplate extends TransactionTemplate {
        @Override
        /** 方法说明：在同步测试事务中直接执行回调，不依赖 Spring 事务代理。 */
        public void executeWithoutResult(Consumer<TransactionStatus> action) {
            action.accept(new SimpleTransactionStatus());
        }
    }

    /** 方法说明：记录变量 Mapper 的单条与批量调用，直接验证数据库 Mapper 边界。 */
    private static FormVariableMapper recordingFormVariableMapper(
            List<FormVariableEntity> upserts, List<List<FormVariableEntity>> batches) {
        return (FormVariableMapper) Proxy.newProxyInstance(
                FormVariableMapper.class.getClassLoader(), new Class<?>[]{FormVariableMapper.class},
                (proxy, method, args) -> {
                    if ("upsert".equals(method.getName())) {
                        upserts.add((FormVariableEntity) args[0]);
                    } else if ("batchUpsert".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<FormVariableEntity> entities = (List<FormVariableEntity>) args[0];
                        batches.add(List.copyOf(entities));
                    }
                    return 0;
                });
    }

    /** 方法说明：记录 Outbox 的单次批量调用及稳定事件 ID，验证事件没有退化成逐条写入。 */
    private static EventOutboxMapper recordingEventOutboxMapper(List<List<EventOutboxEntity>> batches) {
        return (EventOutboxMapper) Proxy.newProxyInstance(
                EventOutboxMapper.class.getClassLoader(), new Class<?>[]{EventOutboxMapper.class},
                (proxy, method, args) -> {
                    if ("batchInsertIgnore".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<EventOutboxEntity> entities = (List<EventOutboxEntity>) args[0];
                        batches.add(List.copyOf(entities));
                    }
                    return defaultValue(method.getReturnType());
                });
    }

    /** 方法说明：记录 fork 组批量 upsert/delete，验证同批次按 forkTokenId 归并。 */
    private static ForkGroupMapper recordingForkGroupMapper(
            List<ForkGroupEntity> upserts, List<Long> deletes) {
        return (ForkGroupMapper) Proxy.newProxyInstance(
                ForkGroupMapper.class.getClassLoader(), new Class<?>[]{ForkGroupMapper.class},
                (proxy, method, args) -> {
                    if ("batchUpsert".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<ForkGroupEntity> entities = (List<ForkGroupEntity>) args[0];
                        upserts.addAll(entities);
                    } else if ("batchDeleteByForkTokenIds".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<Long> forkTokenIds = (List<Long>) args[0];
                        deletes.addAll(forkTokenIds);
                    }
                    return defaultValue(method.getReturnType());
                });
    }

    /** 方法说明：记录控制面真实批量 Mapper 的调用规模，防止聚合逻辑回退到逐条 SQL。 */
    private static WorkflowInstanceMapper recordingWorkflowMapper(
            List<Integer> instanceBatchSizes, List<Integer> nodeBatchSizes,
            List<Integer> transitionBatchSizes) {
        return (WorkflowInstanceMapper) Proxy.newProxyInstance(
                WorkflowInstanceMapper.class.getClassLoader(), new Class<?>[]{WorkflowInstanceMapper.class},
                (proxy, method, args) -> {
                    if ("batchInsertInstances".equals(method.getName())) {
                        instanceBatchSizes.add(((List<?>) args[0]).size());
                    } else if ("batchInsertCurrentNodes".equals(method.getName())) {
                        nodeBatchSizes.add(((List<?>) args[0]).size());
                    } else if ("batchInsertTransitionLogs".equals(method.getName())) {
                        transitionBatchSizes.add(((List<?>) args[0]).size());
                    }
                    return defaultValue(method.getReturnType());
                });
    }

    /** 方法说明：为只需被调用而无需断言返回值的 Mapper 提供零开销内存桩。 */
    @SuppressWarnings("unchecked")
    private static <T> T recordingMapper(Class<T> mapperType) {
        return (T) Proxy.newProxyInstance(
                mapperType.getClassLoader(), new Class<?>[]{mapperType},
                (proxy, method, args) -> defaultValue(method.getReturnType()));
    }

    /** 方法说明：为动态代理返回符合 Mapper 签名的默认值。 */
    private static Object defaultValue(Class<?> returnType) {
        if (returnType == int.class || returnType == long.class || returnType == short.class
                || returnType == byte.class) {
            return 0;
        }
        if (returnType == boolean.class) {
            return false;
        }
        if (List.class.isAssignableFrom(returnType)) {
            return List.of();
        }
        return null;
    }

    @Test
    /** 方法说明：撤回重开节点（newStatus=PENDING/0）时不得作废节点待办任务；仅终态（!=0）才触发批量作废。 */
    void reopenNodeStatusDoesNotVoidPendingTasksWhileTerminalNodeStatusDoes() {
        TransactionTemplate tx = new ImmediateTransactionTemplate();
        List<List<?>> voidRequests = new ArrayList<>();
        TaskInstanceMapper taskMapper = (TaskInstanceMapper) Proxy.newProxyInstance(
                TaskInstanceMapper.class.getClassLoader(), new Class<?>[]{TaskInstanceMapper.class},
                (proxy, method, args) -> {
                    if ("batchVoidPendingByNodesExcluding".equals(method.getName())) {
                        voidRequests.add((List<?>) args[0]);
                        return ((List<?>) args[0]).size();
                    }
                    return defaultValue(method.getReturnType());
                });
        NodeAggregateMapper nodeMapper = (NodeAggregateMapper) Proxy.newProxyInstance(
                NodeAggregateMapper.class.getClassLoader(), new Class<?>[]{NodeAggregateMapper.class},
                (proxy, method, args) -> {
                    if ("batchUpdateStatusesIfVersionMatch".equals(method.getName())) {
                        return ((List<?>) args[0]).size();
                    }
                    return defaultValue(method.getReturnType());
                });
        MyBatisStorageSink sink = new MyBatisStorageSink(
                tx, taskMapper, nodeMapper, null, null,
                recordingMapper(PendingChangeMapper.class),
                recordingMapper(ShardFlushOffsetMapper.class),
                null, null, null);

        ChangeSet reopen = new ChangeSet();
        reopen.setInstanceId(11L);
        reopen.setLsn(1L);
        reopen.setNodeStatusChange(new NodeStatusChange(NodeStatus.APPROVED, NodeStatus.PENDING, 1L, "ap1", 501L));
        sink.write(0, List.of(reopen));
        assertTrue(voidRequests.isEmpty(), "撤回重开节点为 PENDING 时绝不应作废待办");

        ChangeSet terminate = new ChangeSet();
        terminate.setInstanceId(11L);
        terminate.setLsn(2L);
        terminate.setNodeStatusChange(new NodeStatusChange(NodeStatus.PENDING, NodeStatus.APPROVED, 0L, "ap2", 502L));
        sink.write(0, List.of(terminate));
        assertEquals(1, voidRequests.size());
        assertEquals(1, voidRequests.getFirst().size());
    }

    @Test
    /** 方法说明：同一刷盘窗口内出现同 ID 多次变更（approve→recall）时，任务/节点/实例状态均退化为按序应用以保最终态。 */
    void sameBatchDuplicateTaskNodeAndInstanceStatusesExecuteSequentially() {
        TransactionTemplate tx = new ImmediateTransactionTemplate();
        List<Integer> taskStatuses = new ArrayList<>();
        AtomicInteger taskBatchCalls = new AtomicInteger();
        TaskInstanceMapper baseTaskMapper = (TaskInstanceMapper) Proxy.newProxyInstance(
                TaskInstanceMapper.class.getClassLoader(), new Class<?>[]{TaskInstanceMapper.class},
                (proxy, method, args) -> {
                    if ("updateStatusesIfVersionMatch".equals(method.getName())) {
                        taskBatchCalls.incrementAndGet();
                        return ((List<?>) args[0]).size();
                    }
                    if ("updateStatusIfVersionMatch".equals(method.getName())) {
                        taskStatuses.add((Integer) args[1]);
                        return 1;
                    }
                    return defaultValue(method.getReturnType());
                });
        List<Integer> nodeBatchSizes = new ArrayList<>();
        NodeAggregateMapper nodeMapper = (NodeAggregateMapper) Proxy.newProxyInstance(
                NodeAggregateMapper.class.getClassLoader(), new Class<?>[]{NodeAggregateMapper.class},
                (proxy, method, args) -> {
                    if ("batchUpdateStatusesIfVersionMatch".equals(method.getName())) {
                        List<?> items = (List<?>) args[0];
                        nodeBatchSizes.add(items.size());
                        return items.size();
                    }
                    return defaultValue(method.getReturnType());
                });
        List<Integer> instanceBatchSizes = new ArrayList<>();
        List<Long> voidedInstances = new ArrayList<>();
        WorkflowInstanceMapper workflowMapper = (WorkflowInstanceMapper) Proxy.newProxyInstance(
                WorkflowInstanceMapper.class.getClassLoader(), new Class<?>[]{WorkflowInstanceMapper.class},
                (proxy, method, args) -> {
                    if ("batchUpdateStatusesIfCurrent".equals(method.getName())) {
                        List<?> items = (List<?>) args[0];
                        instanceBatchSizes.add(items.size());
                        return items.size();
                    }
                    return defaultValue(method.getReturnType());
                });
        TaskInstanceMapper wrappedTaskMapper = (TaskInstanceMapper) Proxy.newProxyInstance(
                TaskInstanceMapper.class.getClassLoader(), new Class<?>[]{TaskInstanceMapper.class},
                (proxy, method, args) -> {
                    if ("batchVoidPendingByInstances".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<Long> ids = (List<Long>) args[0];
                        voidedInstances.addAll(ids);
                        return ids.size();
                    }
                    return method.invoke(baseTaskMapper, args);
                });
        MyBatisStorageSink sink = new MyBatisStorageSink(
                tx, wrappedTaskMapper, nodeMapper, null, null,
                recordingMapper(PendingChangeMapper.class),
                recordingMapper(ShardFlushOffsetMapper.class),
                null, null, null, null, workflowMapper,
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build(), null, null, null);

        ChangeSet approve = new ChangeSet();
        approve.setInstanceId(21L);
        approve.setLsn(10L);
        approve.getTaskChanges().add(new TaskStatusChange(701L, 0, 1, 0L));
        approve.setNodeStatusChange(new NodeStatusChange(NodeStatus.PENDING, NodeStatus.APPROVED, 0L, "ap1", 601L));
        approve.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "COMPLETED"));

        ChangeSet recall = new ChangeSet();
        recall.setInstanceId(21L);
        recall.setLsn(11L);
        recall.getTaskChanges().add(new TaskStatusChange(701L, 1, 0, 1L));
        recall.setNodeStatusChange(new NodeStatusChange(NodeStatus.APPROVED, NodeStatus.PENDING, 1L, "ap1", 601L));
        recall.setInstanceStatusChange(new InstanceStatusChange("COMPLETED", "RUNNING"));

        sink.write(0, List.of(approve, recall));

        assertEquals(0, taskBatchCalls.get(), "重复 taskId 必须走顺序逐条 CAS");
        assertEquals(List.of(1, 0), taskStatuses);
        assertEquals(List.of(1, 1), nodeBatchSizes, "重复 nodeId 必须拆成按序单条更新");
        assertEquals(List.of(1, 1), instanceBatchSizes, "重复 instanceId 必须拆成按序单条更新");
        assertEquals(List.of(21L), voidedInstances, "仅终态化一步触发实例级作废，复活一步不触发");
    }

    @Test
    /** 方法说明：撤回清除新增变量（newValue=null）时调用 deleteByInstanceAndKey 删除持久化变量行。 */
    void nullNewValueFormVariableDeletesRowOnFlush() {
        TransactionTemplate tx = new ImmediateTransactionTemplate();
        List<FormVariableEntity> upserts = new ArrayList<>();
        List<List<FormVariableEntity>> batches = new ArrayList<>();
        List<String> deletedKeys = new ArrayList<>();
        FormVariableMapper base = recordingFormVariableMapper(upserts, batches);
        FormVariableMapper variableMapper = (FormVariableMapper) Proxy.newProxyInstance(
                FormVariableMapper.class.getClassLoader(), new Class<?>[]{FormVariableMapper.class},
                (proxy, method, args) -> {
                    if ("deleteByInstanceAndKey".equals(method.getName())) {
                        deletedKeys.add(args[0] + ":" + args[1]);
                        return 1;
                    }
                    return method.invoke(base, args);
                });
        MyBatisStorageSink sink = new MyBatisStorageSink(
                tx, null, null, null, variableMapper,
                recordingMapper(PendingChangeMapper.class),
                recordingMapper(ShardFlushOffsetMapper.class),
                null, null, null);

        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(99L);
        cs.setLsn(30L);
        cs.addFormVariableChange(new FormVariableChange("subResult", "\"ok\"", null, null));
        sink.write(0, List.of(cs));

        assertEquals(List.of("99:subResult"), deletedKeys);
        assertTrue(upserts.isEmpty());
        assertTrue(batches.isEmpty());
    }

    @Test
    /** 方法说明：子流程关系 REOPENED 触发 resetToCreated、COMPENSATED_CREATED 触发 restoreFromRecalled、RECALLED 触发 markTerminal('RECALLED')。 */
    void subProcessRelationReopenedCompensatedAndRecalledDispatchExpectedMapperCalls() {
        TransactionTemplate tx = new ImmediateTransactionTemplate();
        List<Long> resets = new ArrayList<>();
        List<Long> compensatedRestores = new ArrayList<>();
        List<String> terminals = new ArrayList<>();
        SubProcessRelationMapper relationMapper = (SubProcessRelationMapper) Proxy.newProxyInstance(
                SubProcessRelationMapper.class.getClassLoader(), new Class<?>[]{SubProcessRelationMapper.class},
                (proxy, method, args) -> {
                    if ("resetToCreated".equals(method.getName())) {
                        resets.add((Long) args[0]);
                        return 1;
                    }
                    if ("restoreFromRecalled".equals(method.getName())) {
                        compensatedRestores.add((Long) args[0]);
                        return 1;
                    }
                    if ("markTerminal".equals(method.getName())) {
                        terminals.add(args[0] + ":" + args[1]);
                        return 1;
                    }
                    return defaultValue(method.getReturnType());
                });
        MyBatisStorageSink sink = new MyBatisStorageSink(
                tx, null, null, null, null,
                recordingMapper(PendingChangeMapper.class),
                recordingMapper(ShardFlushOffsetMapper.class),
                null, null, null, null, null,
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build(), null, null, null, relationMapper);

        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(100L);
        cs.setLsn(40L);
        LocalDateTime now = LocalDateTime.now();
        cs.addSubProcessRelationChange(new SubProcessRelationChange(
                11L, 100L, 1001L, 5001L, "sub", 201L, 2L, 1, "subKey",
                SubProcessCompletionCondition.ALL, 1, SubProcessErrorPolicy.WAIT, List.of(),
                "REOPENED", now, null));
        cs.addSubProcessRelationChange(new SubProcessRelationChange(
                12L, 100L, 1001L, 5001L, "sub", 202L, 2L, 1, "subKey",
                SubProcessCompletionCondition.ALL, 1, SubProcessErrorPolicy.WAIT, List.of(),
                "RECALLED", now, now));
        cs.addSubProcessRelationChange(new SubProcessRelationChange(
                13L, 100L, 1001L, 5001L, "sub", 203L, 2L, 1, "subKey",
                SubProcessCompletionCondition.ALL, 1, SubProcessErrorPolicy.WAIT, List.of(),
                "COMPENSATED_CREATED", now, null));
        sink.write(0, List.of(cs));

        assertEquals(List.of(11L), resets);
        assertEquals(List.of(13L), compensatedRestores);
        assertEquals(List.of("12:RECALLED"), terminals);
    }

    @Test
    /** 方法说明：WriteBuffer 刷盘时批量写入 ActionRecallRecord（回填 LSN）、标记 RECALLED，并按因果顺序处理补偿激活 reactivatedRecordIds。 */
    void actionRecallRecordsBatchInsertMarkRecalledAndReactivateOnFlush() {
        TransactionTemplate tx = new ImmediateTransactionTemplate();
        List<List<ActionRecallRecordEntity>> inserted = new ArrayList<>();
        List<List<Long>> marked = new ArrayList<>();
        List<List<Long>> reactivated = new ArrayList<>();
        List<String> operationOrder = new ArrayList<>();
        ActionRecallRecordMapper recallMapper = (ActionRecallRecordMapper) Proxy.newProxyInstance(
                ActionRecallRecordMapper.class.getClassLoader(), new Class<?>[]{ActionRecallRecordMapper.class},
                (proxy, method, args) -> {
                    if ("batchInsertIgnore".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<ActionRecallRecordEntity> entities = (List<ActionRecallRecordEntity>) args[0];
                        inserted.add(List.copyOf(entities));
                        return entities.size();
                    }
                    if ("batchMarkRecalled".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<Long> ids = (List<Long>) args[0];
                        marked.add(List.copyOf(ids));
                        operationOrder.add("RECALL:" + ids);
                        return ids.size();
                    }
                    if ("batchReactivateByIds".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<Long> ids = (List<Long>) args[0];
                        reactivated.add(List.copyOf(ids));
                        operationOrder.add("REACTIVATE:" + ids);
                        return ids.size();
                    }
                    return defaultValue(method.getReturnType());
                });
        MyBatisStorageSink sink = new MyBatisStorageSink(
                tx, null, null, null, null,
                recordingMapper(PendingChangeMapper.class),
                recordingMapper(ShardFlushOffsetMapper.class),
                null, null, null);
        sink.setActionRecallRecordMapper(recallMapper);

        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(300L);
        cs.setLsn(77L);
        cs.addActionRecallRecord(new ActionRecallRecord(
                901L, 300L, 701L, 501L, "ap1", 1001L, "APPROVE", 88L,
                "ap1", "ACTIVE", "ap2", "ACTIVE", true, false, "RUNNING",
                List.of(new ActionRecallRecord.TaskTransition(701L, 0, 1)),
                List.of(), List.of(), List.of(), List.of(), false, "ACTIVE", 0L, LocalDateTime.now()));
        cs.addRecalledRecordId(801L);
        cs.addRecalledRecordId(802L);
        cs.addReactivatedRecordId(803L);
        sink.write(0, List.of(cs));

        assertEquals(1, inserted.size());
        assertEquals(1, inserted.getFirst().size());
        assertEquals(901L, inserted.getFirst().getFirst().getId());
        assertEquals(77L, inserted.getFirst().getFirst().getActionLsn());
        assertEquals(List.of(List.of(801L, 802L)), marked);
        assertEquals(List.of(List.of(803L)), reactivated);

        // F-R2-02: 同批次既撤回又补偿激活同一 ID（如先回滚再补偿同批落库）必须严格按 ChangeSet 提交顺序执行
        operationOrder.clear();
        ChangeSet recallStep = new ChangeSet();
        recallStep.setInstanceId(301L);
        recallStep.setLsn(78L);
        recallStep.addRecalledRecordId(950L);
        ChangeSet compStep = new ChangeSet();
        compStep.setInstanceId(301L);
        compStep.setLsn(79L);
        compStep.addReactivatedRecordId(950L);
        sink.write(0, List.of(recallStep, compStep));
        assertEquals(List.of("RECALL:[950]", "REACTIVATE:[950]"), operationOrder);

        // F-11: 当 ChangeSet 含撤回/补偿记录但未注入 ActionRecallRecordMapper 时必须 fail-fast 抛错
        MyBatisStorageSink sinkWithoutRecallMapper = new MyBatisStorageSink(
                tx, null, null, null, null,
                recordingMapper(PendingChangeMapper.class),
                recordingMapper(ShardFlushOffsetMapper.class),
                null, null, null);
        assertThrows(IllegalStateException.class, () -> sinkWithoutRecallMapper.write(0, List.of(cs)));
        assertThrows(IllegalStateException.class, () -> sinkWithoutRecallMapper.write(0, List.of(compStep)));
    }

    @Test
    /** 方法说明：F-R2-04 当实例因 businessKey 冲突被标记为墓碑后，WriteBuffer 必须拦截同实例后续 ChangeSet 隔离进死信，绝不落库。 */
    void writeBufferTombstoneIsolatesSubsequentPhantomChangeSetsFromSinkWrite() {
        List<Long> writtenLsns = new ArrayList<>();
        List<Long> deadLetterLsns = new ArrayList<>();
        List<Long> listenerRejectedIds = new ArrayList<>();
        StorageSink recordingSink = new StorageSink() {
            @Override
            /** 方法说明：记录写入的 LSN，并对指定 LSN 注入业务键冲突异常。 */
            public void write(int shardKey, List<ChangeSet> batch) {
                for (ChangeSet cs : batch) {
                    if (cs.getLsn() != null && cs.getLsn() == 100L) {
                        throw new MyBatisStorageSink.BusinessKeyConflictException(
                                "bk-dup", 500L, cs.getInstanceId(), "conflict");
                    }
                    writtenLsns.add(cs.getLsn());
                }
            }

            @Override
            /** 方法说明：将变更集写入死信记录（测试替身）。 */
            public void moveToDeadLetter(ChangeSet changeSet, String detail) {
                deadLetterLsns.add(changeSet.getLsn());
            }

            @Override
            /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
            public long lastCheckpoint(int shardKey) {
                return 0;
            }
        };
        try (WriteBuffer buffer = new WriteBuffer(recordingSink, 100, null)) {
            buffer.setBusinessKeyConflictListener((cs, conflict) ->
                    listenerRejectedIds.add(cs.getInstanceId()));
            ChangeSet conflictStart = new ChangeSet();
            conflictStart.setInstanceId(999L);
            conflictStart.setLsn(100L);
            ChangeSet healthy = new ChangeSet();
            healthy.setInstanceId(500L);
            healthy.setLsn(101L);
            buffer.flushBatch(0, List.of(conflictStart, healthy));

            assertTrue(buffer.isTombstoned(999L));
            assertEquals(List.of(100L), deadLetterLsns);
            assertEquals(List.of(101L), writtenLsns);

            // 后续对同一幻影实例 999L 提交的审批/子变更在 flush 阶段即被墓碑拦截转死信，不再进入 sink.write
            ChangeSet followUpPhantom = new ChangeSet();
            followUpPhantom.setInstanceId(999L);
            followUpPhantom.setLsn(102L);
            buffer.flushBatch(0, List.of(followUpPhantom));

            assertEquals(List.of(100L, 102L), deadLetterLsns);
            assertEquals(List.of(101L), writtenLsns);
            assertEquals(List.of(999L, 999L), listenerRejectedIds);
        }
    }

    @Test
    /** 方法说明：验证新任务落库时优先从 ChangeSet 内存快照提取 processDefId（零额外 DB 查询），缺失时才批量反查实例表。 */
    void applyNewTasksPopulatesProcessDefIdFromChangeSet() {
        List<TaskInstanceEntity> insertedTasks = new ArrayList<>();
        TaskInstanceMapper taskMapper = (TaskInstanceMapper) Proxy.newProxyInstance(
                TaskInstanceMapper.class.getClassLoader(),
                new Class<?>[]{TaskInstanceMapper.class},
                (proxy, method, args) -> {
                    if ("batchInsert".equals(method.getName()) && args != null && args.length == 1) {
                        @SuppressWarnings("unchecked")
                        List<TaskInstanceEntity> list = (List<TaskInstanceEntity>) args[0];
                        insertedTasks.addAll(list);
                        return list.size();
                    }
                    return defaultValue(method.getReturnType());
                });
        WorkflowInstanceMapper instanceMapper = (WorkflowInstanceMapper) Proxy.newProxyInstance(
                WorkflowInstanceMapper.class.getClassLoader(),
                new Class<?>[]{WorkflowInstanceMapper.class},
                (proxy, method, args) -> {
                    if ("findInstancesByIds".equals(method.getName())) {
                        throw new AssertionError("ChangeSet 已携带 processDefId 时不应查实例表");
                    }
                    return defaultValue(method.getReturnType());
                });
        PendingChangeMapper pendingMapper = recordingMapper(PendingChangeMapper.class);
        ShardFlushOffsetMapper offsetMapper = recordingMapper(ShardFlushOffsetMapper.class);
        MyBatisStorageSink sink = new MyBatisStorageSink(
                new ImmediateTransactionTemplate(), taskMapper, null, null, null, pendingMapper,
                offsetMapper, null, null, null, null, instanceMapper,
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build(),
                null, null,
                recordingMapper(com.workflow.persistence.mapper.ExecutionTokenMapper.class),
                null);

        ChangeSet fromStart = new ChangeSet();
        fromStart.setInstanceId(301L);
        fromStart.setLsn(1L);
        fromStart.setInstanceStartChange(new InstanceStartChange(
                301L, 777L, 1, 301L, "RUNNING", Map.of(), LocalDateTime.now(), 88L));
        fromStart.getNewTasks().add(new NewTask(401L, 10L, 88L));

        ChangeSet fromToken = new ChangeSet();
        fromToken.setInstanceId(302L);
        fromToken.setLsn(2L);
        fromToken.addTokenSnapshot(ExecutionToken.root(302L, "ap2", 888L, 2));
        fromToken.getNewTasks().add(new NewTask(402L, 20L, 89L));

        sink.write(0, List.of(fromStart, fromToken));

        assertEquals(2, insertedTasks.size());
        assertEquals(777L, insertedTasks.get(0).getProcessDefId());
        assertEquals(888L, insertedTasks.get(1).getProcessDefId());
    }

    @Test
    /** 方法说明：同批刷盘混有同一分支的 Join 到达与撤回移除时，必须按提交顺序先插后删（重进入时最终保留）。 */
    void applyJoinArrivalsBatchPreservesOrderWhenApproveAndRecallFlushTogether() {
        List<String> ops = new ArrayList<>();
        java.util.Set<Long> persistedTokens = new java.util.LinkedHashSet<>();
        JoinArrivalMapper joinMapper = (JoinArrivalMapper) Proxy.newProxyInstance(
                JoinArrivalMapper.class.getClassLoader(),
                new Class<?>[]{JoinArrivalMapper.class},
                (proxy, method, args) -> {
                    if ("batchInsertIgnore".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<JoinArrivalEntity> rows = (List<JoinArrivalEntity>) args[0];
                        for (JoinArrivalEntity row : rows) {
                            persistedTokens.add(row.getTokenId());
                            ops.add("INSERT:" + row.getTokenId());
                        }
                        return rows.size();
                    }
                    if ("batchDeleteByInstanceAndJoin".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<Long> ids = (List<Long>) args[2];
                        persistedTokens.removeAll(ids);
                        ops.add("DELETE:" + ids);
                        return ids.size();
                    }
                    return defaultValue(method.getReturnType());
                });
        MyBatisStorageSink sink = new MyBatisStorageSink(
                new ImmediateTransactionTemplate(), null, null, null, null,
                recordingMapper(PendingChangeMapper.class),
                recordingMapper(ShardFlushOffsetMapper.class),
                null, null, joinMapper, null, null,
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());

        ChangeSet arrive = new ChangeSet();
        arrive.setInstanceId(500L);
        arrive.setLsn(1L);
        arrive.getJoinArrivals().add(new JoinArrivalChange(500L, "join", 1001L));

        ChangeSet recall = new ChangeSet();
        recall.setInstanceId(500L);
        recall.setLsn(2L);
        recall.getJoinArrivalRemovals().add(new JoinArrivalRemoval(500L, "join", List.of(1001L)));

        sink.write(0, List.of(arrive, recall));
        assertEquals(List.of("INSERT:1001", "DELETE:[1001]"), ops);
        assertTrue(persistedTokens.isEmpty());

        ops.clear();
        ChangeSet reArrive = new ChangeSet();
        reArrive.setInstanceId(500L);
        reArrive.setLsn(3L);
        reArrive.getJoinArrivals().add(new JoinArrivalChange(500L, "join", 1001L));
        sink.write(0, List.of(arrive, recall, reArrive));
        assertEquals(List.of("INSERT:1001", "DELETE:[1001]", "INSERT:1001"), ops);
        assertEquals(java.util.Set.of(1001L), persistedTokens);
    }

    @Test
    /** 方法说明：59-bit Snowflake LSN 生成的确定性审计 ID 必须保持非负且随 LSN 单调递增。 */
    void deterministicAuditIdRemainsPositiveAndMonotonicWithLargeSnowflakeLsn() {
        List<com.workflow.persistence.entity.AuditLogEntity> captured = new ArrayList<>();
        var auditMapper = (com.workflow.persistence.mapper.AuditLogMapper) Proxy.newProxyInstance(
                com.workflow.persistence.mapper.AuditLogMapper.class.getClassLoader(),
                new Class<?>[]{com.workflow.persistence.mapper.AuditLogMapper.class},
                (proxy, method, args) -> {
                    if ("batchInsert".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<com.workflow.persistence.entity.AuditLogEntity> rows =
                                (List<com.workflow.persistence.entity.AuditLogEntity>) args[0];
                        captured.addAll(rows);
                        return rows.size();
                    }
                    return defaultValue(method.getReturnType());
                });
        MyBatisStorageSink sink = new MyBatisStorageSink(
                new ImmediateTransactionTemplate(), null, null, auditMapper, null,
                recordingMapper(PendingChangeMapper.class),
                recordingMapper(ShardFlushOffsetMapper.class),
                null, null, null, null, null,
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());

        ChangeSet first = new ChangeSet();
        first.setInstanceId(100L);
        first.setLsn(401935905947910144L);
        first.getAuditEntries().add(new com.workflow.changeset.AuditEntry(1L, 10L, 88L, "APPROVE", "1", true));

        ChangeSet second = new ChangeSet();
        second.setInstanceId(100L);
        second.setLsn(401935905947910145L);
        second.getAuditEntries().add(new com.workflow.changeset.AuditEntry(1L, 11L, 88L, "RECALL", "2", true));

        sink.write(0, List.of(first, second));
        assertEquals(2, captured.size());
        assertTrue(captured.get(0).getId() > 0L);
        assertTrue(captured.get(1).getId() > 0L);
        assertTrue(captured.get(0).getId() < captured.get(1).getId());
    }

    @Test
    /** 方法说明：W-01 回归——批量刷盘必须按 ChangeSet 局部序号对齐 AuditIdCodec，且单 ChangeSet >=16 条审计不与后续 LSN 碰撞。 */
    void applyAuditEntriesUsesPerChangeSetLocalIndexAndAvoidsOverflowCollision() {
        List<com.workflow.persistence.entity.AuditLogEntity> captured = new ArrayList<>();
        var auditMapper = (com.workflow.persistence.mapper.AuditLogMapper) Proxy.newProxyInstance(
                com.workflow.persistence.mapper.AuditLogMapper.class.getClassLoader(),
                new Class<?>[]{com.workflow.persistence.mapper.AuditLogMapper.class},
                (proxy, method, args) -> {
                    if ("batchInsert".equals(method.getName())) {
                        @SuppressWarnings("unchecked")
                        List<com.workflow.persistence.entity.AuditLogEntity> rows =
                                (List<com.workflow.persistence.entity.AuditLogEntity>) args[0];
                        captured.addAll(rows);
                        return rows.size();
                    }
                    return defaultValue(method.getReturnType());
                });
        MyBatisStorageSink sink = new MyBatisStorageSink(
                new ImmediateTransactionTemplate(), null, null, auditMapper, null,
                recordingMapper(PendingChangeMapper.class),
                recordingMapper(ShardFlushOffsetMapper.class),
                null, null, null, null, null,
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());

        ChangeSet first = new ChangeSet();
        first.setInstanceId(100L);
        first.setLsn(10L);
        for (int i = 0; i < 20; i++) {
            first.getAuditEntries().add(new com.workflow.changeset.AuditEntry(
                    1L, 1000L + i, 88L, "APPROVE", "entry-" + i, true));
        }

        ChangeSet second = new ChangeSet();
        second.setInstanceId(100L);
        second.setLsn(11L);
        second.getAuditEntries().add(new com.workflow.changeset.AuditEntry(2L, 2000L, 88L, "APPROVE", "next-0", true));
        second.getAuditEntries().add(new com.workflow.changeset.AuditEntry(2L, 2001L, 88L, "COMPLETE", "next-1", true));

        sink.write(0, List.of(first, second));
        assertEquals(22, captured.size());

        // 第二个 ChangeSet 落库 ID 必须与局部下标 0/1 的 AuditIdCodec 完全一致（与 PendingChangeStore 叠加去重对齐）
        long expectedSecond0 = com.workflow.common.AuditIdCodec.deterministicId(
                11L, 100L, 2L, 2000L, "APPROVE", 88L, 0);
        long expectedSecond1 = com.workflow.common.AuditIdCodec.deterministicId(
                11L, 100L, 2L, 2001L, "COMPLETE", 88L, 1);
        assertEquals(expectedSecond0, captured.get(20).getId());
        assertEquals(expectedSecond1, captured.get(21).getId());

        // 22 条审计 ID 必须严格两两互异（特别是 lsn=10,index=16 与 lsn=11,index=0 不得碰撞）与全正数
        java.util.Set<Long> uniqueIds = new java.util.HashSet<>();
        for (var entity : captured) {
            assertTrue(entity.getId() > 0L);
            assertTrue(uniqueIds.add(entity.getId()), "检测到审计 ID 碰撞 id=" + entity.getId());
        }
    }

    /** 方法说明：构造仅包含一个变量版本变更的 ChangeSet，避免测试掺入无关持久化行为。 */
    private static ChangeSet variableChangeSet(long lsn, long expectedVersion, String value) {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(99L);
        changeSet.setLsn(lsn);
        changeSet.addFormVariableChange(new FormVariableChange("score", null, value, expectedVersion));
        return changeSet;
    }

    /** 方法说明：构造只包含一个 Outbox 事件的 ChangeSet，事件 ID 由 LSN 和批内序号生成。 */
    private static ChangeSet eventChangeSet(long lsn, long instanceId) {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        changeSet.setNodeId(7L);
        changeSet.setLsn(lsn);
        changeSet.addEventChange(new EventChange("NODE_COMPLETED", instanceId, 7L,
                List.of(101L, 102L), Map.of("source", "test")));
        return changeSet;
    }
}
