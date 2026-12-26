/** 模块说明：实现 MySQL 异步批量落库适配器，使用批量 INSERT 保证高吞吐。 */
package com.workflow.writebuffer;

import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.ForkGroupChange;
import com.workflow.changeset.ForkGroupRemoval;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.common.AuditIdCodec;
import com.workflow.common.Constants;
import com.workflow.persistence.entity.AuditLogEntity;
import com.workflow.persistence.entity.FormVariableEntity;
import com.workflow.persistence.entity.ForkGroupEntity;
import com.workflow.persistence.entity.JoinArrivalEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.CurrentNodeEntity;
import com.workflow.persistence.entity.NodeTransitionLogEntity;
import com.workflow.persistence.mapper.AuditLogMapper;
import com.workflow.persistence.mapper.DeadLetterMapper;
import com.workflow.persistence.mapper.FormVariableMapper;
import com.workflow.persistence.mapper.ForkGroupMapper;
import com.workflow.persistence.mapper.InstanceFlagMapper;
import com.workflow.persistence.mapper.JoinArrivalMapper;
import com.workflow.persistence.mapper.NodeAggregateMapper;
import com.workflow.persistence.mapper.PendingChangeMapper;
import com.workflow.persistence.mapper.ShardFlushOffsetMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.TaskRelationMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.persistence.mapper.EventOutboxMapper;
import com.workflow.persistence.mapper.ScheduledJobMapper;
import com.workflow.persistence.mapper.ExecutionTokenMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.persistence.mapper.ActionRecallRecordMapper;
import com.workflow.persistence.mapper.NodeDesignationMapper;
import com.workflow.persistence.mapper.FormDataMapper;
import com.workflow.persistence.entity.FormDataHeadEntity;
import com.workflow.changeset.FormRevisionChange;
import com.workflow.persistence.mapper.ReturnRouteStateMapper;
import com.workflow.persistence.entity.SubProcessRelationEntity;
import com.workflow.persistence.entity.ActionRecallRecordEntity;
import com.workflow.persistence.entity.NodeDesignationEntity;
import com.workflow.persistence.entity.ReturnRouteStateEntity;
import com.workflow.changeset.ActionRecallRecord;
import com.workflow.changeset.NodeDesignationChange;
import com.workflow.changeset.ReturnRouteChange;
import com.workflow.persistence.entity.ExecutionTokenEntity;
import com.workflow.persistence.entity.TaskRelationEntity;
import com.workflow.persistence.entity.EventOutboxEntity;
import com.workflow.persistence.entity.ScheduledJobEntity;
import com.workflow.persistence.entity.ShardFlushOffsetEntity;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.persistence.entity.PendingChangeEntity;
import com.workflow.infra.datasource.MyBatisSqlMetricsInterceptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.DefaultTransactionDefinition;
import java.util.Objects;
import com.workflow.common.ShardHash;
import com.workflow.changeset.SubProcessRelationChange;
import com.workflow.changeset.ActivationIntent;
import com.workflow.common.InstanceStatusCodec;
import com.workflow.persistence.mapper.ActivationIntentMapper;
import com.workflow.persistence.entity.ActivationIntentEntity;


/**
 * MySQL 运行时落库适配器。批次在同一事务中提交，使用批量 INSERT 避免 N+1。
 *
 * 依赖说明：
 * - applyChangeSet 内部先收集所有实体到列表，再调用 batchInsert/batchUpsert 一次性写入。
 * - markFlushed 也批量执行，避免逐条 UPDATE。
 * - 乐观锁冲突表示命令竞争，交给 WriteBuffer 收敛，不作为坏数据写入死信。
 */
public class MyBatisStorageSink implements StorageSink {
    private static final Logger log = LoggerFactory.getLogger(MyBatisStorageSink.class);
    private final TransactionTemplate transactionTemplate;
    private final TaskInstanceMapper taskMapper;
    private final NodeAggregateMapper nodeMapper;
    private final AuditLogMapper auditMapper;
    private final FormVariableMapper variableMapper;
    private final PendingChangeMapper pendingMapper;
    private final ShardFlushOffsetMapper offsetMapper;
    private final DeadLetterMapper deadLetterMapper;
    private final InstanceFlagMapper instanceFlagMapper;
    private final JoinArrivalMapper joinArrivalMapper;
    private final TaskRelationMapper taskRelationMapper;
    private final WorkflowInstanceMapper workflowInstanceMapper;
    private final ObjectMapper objectMapper;
    private final EventOutboxMapper eventOutboxMapper;
    private final ScheduledJobMapper scheduledJobMapper;
    private final ExecutionTokenMapper executionTokenMapper;
    private final SubProcessRelationMapper subProcessRelationMapper;
    /** 激活意图 Mapper：可选注入，未注入时跳过意图落库（兼容旧测试/扩展方）。 */
    private volatile ActivationIntentMapper activationIntentMapper;
    /** 网关 fork 组 Mapper：可选注入；有 fork 变更却未注入时 fail-fast，避免恢复语义静默降级。 */
    private volatile ForkGroupMapper forkGroupMapper;
    /** 动作级撤回台账 Mapper：可选注入，随同批次持久化可撤回台账及 RECALLED 标记。 */
    private volatile ActionRecallRecordMapper actionRecallRecordMapper;
    /** 动态指派记录 Mapper：可选注入，随同批次幂等持久化审批人/网关分支指派历史。 */
    private volatile NodeDesignationMapper nodeDesignationMapper;
    /** 退回路由状态 Mapper：可选注入，随同批次维护直送栈与退回开始节点状态。 */
    private volatile ReturnRouteStateMapper returnRouteStateMapper;
    /** 温层表单数据 Mapper：可选注入，批量提交 STAGED 修订并推进 form_data_head 指针。 */
    private volatile FormDataMapper formDataMapper;
    /** 统一运行时指标；保持可选，兼容独立单元测试和扩展方构造器。 */
    private volatile EngineMetrics metrics;
    /** 显式事务管理器：注入后 writeBatches 走显式 BEGIN/COMMIT 路径，
     * 才能把事务耗时拆为 prepare/execute/commit 三个阶段归因。 */
    private volatile PlatformTransactionManager transactionManager;

    /** 方法说明：注入运行时表、WAL 状态和死信表的持久化依赖。 */
    public MyBatisStorageSink(
            TransactionTemplate transactionTemplate,
            TaskInstanceMapper taskMapper,
            NodeAggregateMapper nodeMapper,
            AuditLogMapper auditMapper,
            FormVariableMapper variableMapper,
            PendingChangeMapper pendingMapper,
            ShardFlushOffsetMapper offsetMapper,
            DeadLetterMapper deadLetterMapper,
            InstanceFlagMapper instanceFlagMapper,
            JoinArrivalMapper joinArrivalMapper) {
        this(transactionTemplate, taskMapper, nodeMapper, auditMapper, variableMapper,
                pendingMapper, offsetMapper, deadLetterMapper, instanceFlagMapper,
                joinArrivalMapper, null, null, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build(), null, null);
    }

    /** 方法说明：注入完整控制面持久化依赖，支持启动 ChangeSet 和任务关系原子落库。 */
    public MyBatisStorageSink(
            TransactionTemplate transactionTemplate,
            TaskInstanceMapper taskMapper,
            NodeAggregateMapper nodeMapper,
            AuditLogMapper auditMapper,
            FormVariableMapper variableMapper,
            PendingChangeMapper pendingMapper,
            ShardFlushOffsetMapper offsetMapper,
            DeadLetterMapper deadLetterMapper,
            InstanceFlagMapper instanceFlagMapper,
            JoinArrivalMapper joinArrivalMapper,
            TaskRelationMapper taskRelationMapper,
            WorkflowInstanceMapper workflowInstanceMapper,
            ObjectMapper objectMapper,
            EventOutboxMapper eventOutboxMapper,
            ScheduledJobMapper scheduledJobMapper) {
        this(transactionTemplate, taskMapper, nodeMapper, auditMapper, variableMapper, pendingMapper,
                offsetMapper, deadLetterMapper, instanceFlagMapper, joinArrivalMapper, taskRelationMapper,
                workflowInstanceMapper, objectMapper, eventOutboxMapper, scheduledJobMapper, null);
    }

    /** 方法说明：注入支持 ExecutionToken 快照批量刷盘的完整 Sink。 */
    public MyBatisStorageSink(
            TransactionTemplate transactionTemplate,
            TaskInstanceMapper taskMapper,
            NodeAggregateMapper nodeMapper,
            AuditLogMapper auditMapper,
            FormVariableMapper variableMapper,
            PendingChangeMapper pendingMapper,
            ShardFlushOffsetMapper offsetMapper,
            DeadLetterMapper deadLetterMapper,
            InstanceFlagMapper instanceFlagMapper,
            JoinArrivalMapper joinArrivalMapper,
            TaskRelationMapper taskRelationMapper,
            WorkflowInstanceMapper workflowInstanceMapper,
            ObjectMapper objectMapper,
            EventOutboxMapper eventOutboxMapper,
            ScheduledJobMapper scheduledJobMapper,
            ExecutionTokenMapper executionTokenMapper) {
        this(transactionTemplate, taskMapper, nodeMapper, auditMapper, variableMapper, pendingMapper,
                offsetMapper, deadLetterMapper, instanceFlagMapper, joinArrivalMapper, taskRelationMapper,
                workflowInstanceMapper, objectMapper, eventOutboxMapper, scheduledJobMapper,
                executionTokenMapper, null);
    }

    /** 方法说明：注入支持子流程关系表持久化的完整 Sink（父等待关系与 ChangeSet 同事务落库）。 */
    public MyBatisStorageSink(
            TransactionTemplate transactionTemplate,
            TaskInstanceMapper taskMapper,
            NodeAggregateMapper nodeMapper,
            AuditLogMapper auditMapper,
            FormVariableMapper variableMapper,
            PendingChangeMapper pendingMapper,
            ShardFlushOffsetMapper offsetMapper,
            DeadLetterMapper deadLetterMapper,
            InstanceFlagMapper instanceFlagMapper,
            JoinArrivalMapper joinArrivalMapper,
            TaskRelationMapper taskRelationMapper,
            WorkflowInstanceMapper workflowInstanceMapper,
            ObjectMapper objectMapper,
            EventOutboxMapper eventOutboxMapper,
            ScheduledJobMapper scheduledJobMapper,
            ExecutionTokenMapper executionTokenMapper,
            SubProcessRelationMapper subProcessRelationMapper) {
        this.transactionTemplate = transactionTemplate;
        this.taskMapper = taskMapper;
        this.nodeMapper = nodeMapper;
        this.auditMapper = auditMapper;
        this.variableMapper = variableMapper;
        this.pendingMapper = pendingMapper;
        this.offsetMapper = offsetMapper;
        this.deadLetterMapper = deadLetterMapper;
        this.instanceFlagMapper = instanceFlagMapper;
        this.joinArrivalMapper = joinArrivalMapper;
        this.taskRelationMapper = taskRelationMapper;
        this.workflowInstanceMapper = workflowInstanceMapper;
        this.objectMapper = objectMapper;
        this.eventOutboxMapper = eventOutboxMapper;
        this.scheduledJobMapper = scheduledJobMapper;
        this.executionTokenMapper = executionTokenMapper;
        this.subProcessRelationMapper = subProcessRelationMapper;
    }

    /** 方法说明：注入激活意图 Mapper；未注入时跳过意图落库（兼容旧测试/扩展方）。 */
    public void setActivationIntentMapper(ActivationIntentMapper mapper) {
        this.activationIntentMapper = mapper;
    }

    /** 方法说明：注入网关 fork 组 Mapper（生产装配必须注入，恢复链路依赖该表）。 */
    public void setForkGroupMapper(ForkGroupMapper mapper) {
        this.forkGroupMapper = mapper;
    }

    /** 方法说明：注入动作级撤回台账 Mapper（随同事务批量持久化/更新撤回状态）。 */
    public void setActionRecallRecordMapper(ActionRecallRecordMapper mapper) {
        this.actionRecallRecordMapper = mapper;
    }

    /** 方法说明：注入动态指派记录 Mapper（随同事务批量写入指派历史）。 */
    public void setNodeDesignationMapper(NodeDesignationMapper mapper) {
        this.nodeDesignationMapper = mapper;
    }

    /** 方法说明：注入退回路由状态 Mapper（随同事务维护直送栈与退回开始节点状态）。 */
    public void setReturnRouteStateMapper(ReturnRouteStateMapper mapper) {
        this.returnRouteStateMapper = mapper;
    }

    /** 方法说明：注入温层表单数据 Mapper（随同事务提交 STAGED 修订并按单调 LSN 推进 head 指针）。 */
    public void setFormDataMapper(FormDataMapper mapper) {
        this.formDataMapper = mapper;
    }

    /**
     * 方法说明：注入运行时指标，不改变 Sink 的业务构造契约。
     *
     * <p>指标只在事务边界采样，不参与提交判断，也不在热路径执行额外 IO；未注入时
     * 保持原有行为，便于旧测试和外部扩展继续使用。</p>
     */
    public void setEngineMetrics(EngineMetrics metrics) {
        this.metrics = metrics;
    }

    /** 方法说明：注入显式事务管理器，启用 prepare/execute/commit 三阶段归因路径。 */
    public void setTransactionManager(PlatformTransactionManager transactionManager) {
        this.transactionManager = transactionManager;
    }

    /** 兼容已有扩展方构造方式，事件和调度持久化默认关闭。 */
    public MyBatisStorageSink(
            TransactionTemplate transactionTemplate, TaskInstanceMapper taskMapper, NodeAggregateMapper nodeMapper,
            AuditLogMapper auditMapper, FormVariableMapper variableMapper, PendingChangeMapper pendingMapper,
            ShardFlushOffsetMapper offsetMapper, DeadLetterMapper deadLetterMapper, InstanceFlagMapper instanceFlagMapper,
            JoinArrivalMapper joinArrivalMapper, TaskRelationMapper taskRelationMapper,
            WorkflowInstanceMapper workflowInstanceMapper, ObjectMapper objectMapper) {
        this(transactionTemplate, taskMapper, nodeMapper, auditMapper, variableMapper, pendingMapper, offsetMapper,
                deadLetterMapper, instanceFlagMapper, joinArrivalMapper, taskRelationMapper, workflowInstanceMapper,
                objectMapper, null, null);
    }

    @Override
    /** 方法说明：在事务中批量应用变更集，使用批量 INSERT 和批量 markFlushed。 */
    public void write(int shardKey, List<ChangeSet> batch) {
        writeBatches(Map.of(shardKey, batch));
    }

    @Override
    /** 方法说明：MyBatis Sink 能在同一事务内执行跨分片真批量。 */
    public boolean supportsCrossShardBatching() {
        return true;
    }

    @Override
    /**
     * 方法说明：在一个事务中应用多个分片的独立变更集。
     *
     * <p>这是 MySQL 强一致 ACK 的跨分片真批量边界：每个实例只在一个分片内
     * 串行到达，聚合不会改变实例内顺序；事务结束后再分别推进每个分片的前缀
     * checkpoint，恢复时仍可按分片重放。</p>
     */
    public void writeBatches(Map<Integer, List<ChangeSet>> batches) {
        if (batches == null || batches.isEmpty()) {
            return;
        }
        List<ChangeSet> flattened = batches.values().stream()
                .flatMap(List::stream)
                .toList();
        if (flattened.isEmpty()) {
            return;
        }
        log.debug("MySQL Sink 开始跨分片批量落库 shardCount={} batchSize={}", batches.size(), flattened.size());
        long startedNanos = System.nanoTime();
        boolean committed = false;
        PlatformTransactionManager manager = transactionManager;
        if (manager == null) {
            // 未注入显式事务管理器时保持原 TransactionTemplate 行为，兼容旧测试和扩展方。
            try {
                transactionTemplate.executeWithoutResult(status -> applyBatch(flattened, batches));
                committed = true;
            } catch (TransientDataAccessException error) {
                throw new RetryableStorageException("temporary MySQL failure while flushing shard batch count="
                        + batches.size(), error);
            } finally {
                recordTransaction(committed, flattened.size(), startedNanos);
            }
            return;
        }
        // 显式事务路径：事务耗时拆为 prepare（事务开始到第一条 SQL）、execute（SQL 之和）、
        // commit（redo fsync + 提交锁 + commit 网络往返），用于目标库性能归因。
        TransactionDefinition definition = new DefaultTransactionDefinition();
        TransactionStatus status = manager.getTransaction(definition);
        try {
            long sqlBaseline = MyBatisSqlMetricsInterceptor.takeThreadSqlNanos();
            applyBatch(flattened, batches);
            long sqlNanos = MyBatisSqlMetricsInterceptor.takeThreadSqlNanos();
            long commitStartedNanos = System.nanoTime();
            manager.commit(status);
            EngineMetrics currentMetrics = metrics;
            if (currentMetrics != null) {
                currentMetrics.storageSqlExecution(sqlNanos);
                currentMetrics.storageCommit(System.nanoTime() - commitStartedNanos);
            }
            committed = true;
        } catch (TransientDataAccessException error) {
            rollbackQuietly(status, manager);
            throw new RetryableStorageException("temporary MySQL failure while flushing shard batch count="
                    + batches.size(), error);
        } catch (RuntimeException error) {
            rollbackQuietly(status, manager);
            throw error;
        } finally {
            recordTransaction(committed, flattened.size(), startedNanos);
        }
    }

    /** 方法说明：记录一次 Sink 事务的总耗时、ChangeSet 数和提交结果。 */
    private void recordTransaction(boolean committed, int changeSetCount, long startedNanos) {
        EngineMetrics currentMetrics = metrics;
        if (currentMetrics != null) {
            currentMetrics.storageTransactionFinished(committed, changeSetCount,
                    System.nanoTime() - startedNanos);
        }
    }

    /** 方法说明：事务已开启但提交失败时回滚，避免连接泄漏和脏状态。 */
    private void rollbackQuietly(TransactionStatus status, PlatformTransactionManager manager) {
        try {
            if (!status.isCompleted()) {
                manager.rollback(status);
            }
        } catch (RuntimeException rollbackError) {
            log.warn("MySQL Sink 事务回滚失败，交由连接池和恢复链路收敛", rollbackError);
        }
    }

    /** 方法说明：事务内执行全部批次落库语义，TransactionTemplate 与显式事务路径共用。
     * 各 apply 步骤分段计时（debug 级），用于压测定位 SQL 级耗时根因。 */
    private void applyBatch(List<ChangeSet> flattened, Map<Integer, List<ChangeSet>> batches) {
        ChangeSetBatch aggregated = ChangeSetBatch.collect(flattened);
        log.debug("MySQL Sink 批次实体统计 changeSets={} shardCount={} tasks={} events={} variables={} audits={} relations={}",
                flattened.size(), batches.size(), aggregated.newTasks().size(), aggregated.events().size(),
                aggregated.variables().size(), aggregated.audits().size(), aggregated.relations().size());

        // 本地 WAL 已经完成 fsync；这里把其 LSN/JSON 镜像写入 MySQL，便于查询、运维和历史兼容。
        timed("walMirrors", () -> applyWalMirrors(flattened));
        timed("controlPlane", () -> applyControlPlaneChanges(aggregated));
        // 任务必须先插入，之后才能执行同批次中的任务 CAS、关系和节点状态变更。
        timed("newTasks", () -> applyNewTasks(aggregated));
        timed("taskPeerLinks", () -> applyTaskPeerLinks(flattened));
        // 状态变更跨 ChangeSet 合并为固定次数 SQL（不随批次大小增长），
        // 避免“每 ChangeSet 一次 SQL”把 200 条批次退化成 200 次往返。
        timed("taskStatus", () -> applyTaskStatusChangesBatch(flattened));
        timed("nodeStatus", () -> applyNodeStatusChangesBatch(flattened));
        timed("forkGroups", () -> applyForkGroups(flattened));
        timed("joinArrivals", () -> applyJoinArrivalsBatch(flattened));
        timed("instanceStatus", () -> applyInstanceStatusChangesBatch(flattened));
        timed("taskRelations", () -> applyTaskRelations(aggregated));
        timed("auditEntries", () -> applyAuditEntries(aggregated));
        timed("formVariables", () -> applyFormVariables(aggregated));
        timed("scheduledJobs", () -> applyScheduledJobs(aggregated));
        timed("events", () -> applyEvents(aggregated));
        timed("activationIntents", () -> applyActivationIntents(aggregated));
        timed("tokenSnapshots", () -> applyTokenSnapshots(flattened));
        timed("subProcessRelations", () -> applySubProcessRelations(flattened));
        timed("actionRecallRecords", () -> applyActionRecallRecords(flattened));
        timed("nodeDesignations", () -> applyNodeDesignations(flattened));
        timed("returnRouteStates", () -> applyReturnRouteStates(flattened));
        timed("formRevisions", () -> applyFormRevisions(flattened));
        timed("definitionRebinds", () -> applyDefinitionRebinds(flattened));

        List<ShardFlushOffsetEntity> offsets = new ArrayList<>(batches.size());
        for (Map.Entry<Integer, List<ChangeSet>> entry : batches.entrySet()) {
            long maxLsn = 0L;
            for (ChangeSet cs : entry.getValue()) {
                Long lsn = cs.getLsn();
                if (lsn != null && lsn > maxLsn) {
                    maxLsn = lsn;
                }
            }
            if (maxLsn > 0L) {
                offsets.add(new ShardFlushOffsetEntity(entry.getKey(), maxLsn));
            }
        }
        if (!offsets.isEmpty()) {
            // 跨分片事务的 checkpoint 也必须是真批量，不能把 N 个分片重新退化成 N 次 UPDATE。
            offsetMapper.advanceBatch(offsets);
        }
        log.debug("MySQL Sink 跨分片批量落库完成 shardCount={} batchSize={}", batches.size(), flattened.size());
    }

    /** 方法说明：将本地 WAL 批量镜像到 pending_change，显式使用 Snowflake LSN，不触发自增锁。 */
    private void applyWalMirrors(List<ChangeSet> changeSets) {
        List<PendingChangeEntity> entities = new ArrayList<>(changeSets.size());
        for (ChangeSet changeSet : changeSets) {
            if (changeSet.getLsn() == null || changeSet.getLsn() <= 0) {
                throw new IllegalStateException("local WAL ChangeSet must have a positive LSN");
            }
            PendingChangeEntity entity = new PendingChangeEntity();
            entity.setId(changeSet.getLsn());
            entity.setInstanceId(changeSet.getInstanceId());
            entity.setShardKey(ShardHash.shardOf(changeSet.getInstanceId(), Constants.SHARD_COUNT));
            entity.setTraceId(changeSet.getTraceId() == null ? "" : changeSet.getTraceId());
            entity.setGroupCommitChannel(entity.getShardKey());
            entity.setChangeSetJson(serializeChangeSet(changeSet));
            entity.setCrossNodeDispatched(changeSet.hasCrossNodeCommands() ? 0 : 1);
            entities.add(entity);
        }
        if (!entities.isEmpty()) {
            // 该 INSERT 与业务表、checkpoint 位于同一事务；直接写已提交状态，
            // 消除“先 status=0 再 UPDATE status=1”的冗余数据库往返。
            pendingMapper.batchInsertCommittedMirror(entities);
        }
    }

    /** 方法说明：序列化 WAL 镜像，保证 MySQL 查询和本地文件内容一致。 */
    private String serializeChangeSet(ChangeSet changeSet) {
        try {
            return objectMapper.writeValueAsString(changeSet);
        } catch (JacksonException error) {
            throw new IllegalStateException("Failed to serialize WAL mirror", error);
        }
    }

    /** 方法说明：按 Token ID 去重后批量 upsert 快照，确保异步落库不丢失启动/命令运行态。 */
    private void applyTokenSnapshots(List<ChangeSet> changeSets) {
        if (executionTokenMapper == null) {
            boolean hasSnapshots = changeSets.stream().anyMatch(changeSet -> !changeSet.getTokenSnapshots().isEmpty());
            if (hasSnapshots) {
                throw new IllegalStateException("ExecutionTokenMapper is required for token snapshots");
            }
            return;
        }
        Map<Long, ExecutionTokenEntity> latest = new LinkedHashMap<>();
        for (ChangeSet changeSet : changeSets) {
            for (ExecutionToken token : changeSet.getTokenSnapshots()) {
                latest.put(token.tokenId(), ExecutionTokenEntity.fromToken(
                        changeSet.getInstanceId(), changeSet.getLsn(), token, objectMapper));
            }
        }
        if (!latest.isEmpty()) {
            executionTokenMapper.batchUpsertSnapshots(new ArrayList<>(latest.values()));
        }
    }

    @Override
    /** 方法说明：将无法持久化的变更集写入死信记录并标记 WAL 为死信状态，隔离坏数据。 */
    public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) {
        log.error("ChangeSet 写入死信 instanceId={} nodeId={} lsn={} detail={}",
                changeSet.getInstanceId(), changeSet.getNodeId(), changeSet.getLsn(), errorDetail);
        transactionTemplate.executeWithoutResult(status -> {
            deadLetterMapper.insert(changeSet.getLsn(), changeSet.getInstanceId(), errorDetail);
            pendingMapper.markDead(changeSet.getLsn());
            instanceFlagMapper.markPendingError(changeSet.getInstanceId(),
                    errorDetail.length() > 255 ? errorDetail.substring(0, 255) : errorDetail);
        });
    }

    @Override
    /** 方法说明：确认任务/节点版本竞争已被业务上的另一条命令覆盖，不标记实例异常。 */
    public void acknowledgeExpectedConflict(int shardKey, ChangeSet changeSet, String detail) {
        log.info("ChangeSet 因乐观锁竞争被收敛，不进入死信 instanceId={} nodeId={} lsn={} detail={}",
                changeSet.getInstanceId(), changeSet.getNodeId(), changeSet.getLsn(), detail);
        transactionTemplate.executeWithoutResult(status -> {
            pendingMapper.markFlushed(changeSet.getLsn());
            offsetMapper.advance(shardKey, changeSet.getLsn());
        });
    }

    @Override
    /** 方法说明：读取指定分片已经成功刷盘的最后 WAL 序号。 */
    public long lastCheckpoint(int shardKey) {
        Long checkpoint = offsetMapper.selectLastFlushedLsn(shardKey);
        return checkpoint == null ? 0L : checkpoint;
    }

    /** 方法说明：跨 ChangeSet 批量落启动实例、当前节点和流转记录，保持同一事务原子提交。 */
    private void applyControlPlaneChanges(ChangeSetBatch batch) {
        if (workflowInstanceMapper == null) {
            boolean hasControlPlane = batch.changeSets().stream().anyMatch(changeSet ->
                    changeSet.getInstanceStartChange() != null || changeSet.getCurrentNodeChange() != null
                            || !changeSet.getTransitionLogChanges().isEmpty());
            if (hasControlPlane) {
                throw new IllegalStateException("WorkflowInstanceMapper is required for startup changes");
            }
            return;
        }
        // 展平批次内启动、当前节点与流转记录，并按实体类型聚合后批量写入
        List<ProcessInstanceEntity> instances = new ArrayList<>();
        Map<String, CurrentNodeEntity> currentNodes = new LinkedHashMap<>();
        List<NodeTransitionLogEntity> transitions = new ArrayList<>();
        for (ChangeSet changeSet : batch.changeSets()) {
            InstanceStartChange start = changeSet.getInstanceStartChange();
            if (start != null) {
                ProcessInstanceEntity entity = new ProcessInstanceEntity(
                        start.instanceId(), start.processDefId(), start.definitionVersion(),
                        statusCode(start.status()), start.startedBy(), serializeVariables(start.variables()),
                        start.startedAt(), null);
                entity.setBusinessKey(start.businessKey());
                entity.setSummaryTitle(start.summaryTitle());
                entity.setTenantId(start.tenantId() == null ? com.workflow.tenant.TenantContext.LEGACY_TENANT : start.tenantId());
                entity.setParentProcessInstanceId(start.parentProcessInstanceId());
                entity.setParentActivityId(start.parentActivityId());
                entity.setSubProcessDepth(start.subProcessDepth());
                instances.add(entity);
            }
            var current = changeSet.getCurrentNodeChange();
            if (current != null) {
                currentNodes.put(current.instanceId() + ":" + current.nodeId(), new CurrentNodeEntity(
                        current.instanceId(), current.nodeId(), current.nodeDefKey(),
                        current.status(), current.activatedAt()));
            }
            for (var transition : changeSet.getTransitionLogChanges()) {
                transitions.add(new NodeTransitionLogEntity(
                        transition.recordId(), transition.instanceId(), transition.fromNodeDefKey(),
                        transition.toNodeDefKey(), transition.transitionType(), changeSet.getLsn(),
                        transition.occurredAt()));
            }
        }
        if (!instances.isEmpty()) {
            validateAndInsertInstances(instances);
        }
        if (!currentNodes.isEmpty()) {
            workflowInstanceMapper.batchInsertCurrentNodes(new ArrayList<>(currentNodes.values()));
        }
        if (!transitions.isEmpty()) {
            workflowInstanceMapper.batchInsertTransitionLogs(transitions);
        }
    }

    /**
     * 写入 process_instance 并校验 business_key 归属：
     * batchInsertInstances 使用 ON DUPLICATE KEY UPDATE id=id 兼容同实例 WAL 重放；
     * 若不同 instanceId 携带了同一个 business_key，则立即抛 OptimisticConflictException 回滚整批，
     * 防止主表被静默忽略而任务/Token/事件等子表却落库成孤儿脏数据。
     */
    private void validateAndInsertInstances(List<ProcessInstanceEntity> instances) {
        Map<String, Long> batchOwners = new LinkedHashMap<>();
        for (ProcessInstanceEntity entity : instances) {
            String businessKey = entity.getBusinessKey();
            if (businessKey == null || businessKey.isBlank()) {
                continue;
            }
            Long existingOwner = batchOwners.putIfAbsent(businessKey, entity.getId());
            if (existingOwner != null && !existingOwner.equals(entity.getId())) {
                throw new BusinessKeyConflictException(
                        businessKey, existingOwner, entity.getId(),
                        "duplicate businessKey in batch: businessKey=" + businessKey
                                + ", ownerInstanceId=" + existingOwner
                                + ", rejectedInstanceId=" + entity.getId());
            }
        }
        workflowInstanceMapper.batchInsertInstances(instances);
        if (batchOwners.isEmpty()) {
            return;
        }
        List<ProcessInstanceEntity> persisted =
                workflowInstanceMapper.findInstancesByBusinessKeys(new ArrayList<>(batchOwners.keySet()));
        if (persisted == null) {
            return;
        }
        for (ProcessInstanceEntity row : persisted) {
            String businessKey = row.getBusinessKey();
            Long expectedId = batchOwners.get(businessKey);
            if (expectedId != null && row.getId() != null && !expectedId.equals(row.getId())) {
                throw new BusinessKeyConflictException(
                        businessKey, row.getId(), expectedId,
                        "businessKey conflict: businessKey=" + businessKey
                                + ", ownerInstanceId=" + row.getId()
                                + ", rejectedInstanceId=" + expectedId);
            }
        }
    }

    /** 方法说明：跨 ChangeSet 批量落子流程等待关系：CREATED 插入、REOPENED/COMPENSATED_CREATED 重置 CREATED、终态按 id 幂等 CAS 更新。 */
    private void applySubProcessRelations(List<ChangeSet> changeSets) {
        if (subProcessRelationMapper == null) {
            return;
        }
        List<SubProcessRelationEntity> inserts = new ArrayList<>();
        List<SubProcessRelationChange> updates = new ArrayList<>();
        for (ChangeSet changeSet : changeSets) {
            changeSet.getSubProcessRelationChanges().forEach(change -> {
                if ("CREATED".equals(change.status())) {
                    inserts.add(toRelationEntity(change));
                } else {
                    updates.add(change);
                }
            });
        }
        if (!inserts.isEmpty()) {
            subProcessRelationMapper.batchInsert(inserts);
        }
        for (SubProcessRelationChange update : updates) {
            if ("REOPENED".equals(update.status())) {
                subProcessRelationMapper.resetToCreated(update.id());
            } else if ("COMPENSATED_CREATED".equals(update.status())) {
                // 撤回补偿专用：仅允许从 RECALLED 恢复为 CREATED，保持正常 resetToCreated 严格门禁不被放宽
                subProcessRelationMapper.restoreFromRecalled(update.id());
            } else {
                int updated = subProcessRelationMapper.markTerminal(update.id(), update.status(), update.completedAt());
                if (updated == 0 && "RECALLED".equals(update.status())) {
                    // 关系 CREATED 尚未落库时若撤回 RECALLED 先刷盘，直接以 RECALLED 幂等插入；后续 CREATED 的 ON DUPLICATE KEY UPDATE id=id 不会覆盖
                    subProcessRelationMapper.insert(toRelationEntity(update));
                }
            }
        }
    }

    /** 方法说明：把子流程关系变更转换为持久化实体，变量回写列表序列化为 JSON。 */
    private SubProcessRelationEntity toRelationEntity(SubProcessRelationChange change) {
        SubProcessRelationEntity entity = new SubProcessRelationEntity();
        entity.setId(change.id());
        entity.setParentInstanceId(change.parentInstanceId());
        entity.setParentTokenId(change.parentTokenId());
        entity.setParentNodeId(change.parentNodeId());
        entity.setParentNodeDefKey(change.parentNodeDefKey());
        entity.setChildInstanceId(change.childInstanceId());
        entity.setChildProcessDefId(change.childProcessDefId());
        entity.setChildProcessDefVersion(change.childProcessDefVersion());
        entity.setChildProcessKey(change.childProcessKey());
        entity.setCompletionCondition(change.completionCondition().name());
        entity.setRequiredCount(change.requiredCount());
        entity.setOnErrorPolicy(change.onErrorPolicy().name());
        entity.setWritebackVariablesJson(serializeVariablesAsString(change.writebackVariables()));
        entity.setStatus(change.status());
        entity.setCreatedAt(change.createdAt());
        entity.setCompletedAt(change.completedAt());
        entity.setUpdatedAt(LocalDateTime.now());
        return entity;
    }

    /** 方法说明：把字符串列表序列化为 JSON 字符串，用于变量回写配置落库。 */
    private String serializeVariablesAsString(List<String> values) {
        try {
            return objectMapper.writeValueAsString(values == null ? List.of() : values);
        } catch (JacksonException error) {
            throw new IllegalStateException("无法序列化子流程回写变量列表", error);
        }
    }

    /** 方法说明：与任务创建同事务写入节点级超时调度任务，使用确定性 ID 保证 replay 幂等。 */
    private void applyScheduledJobs(ChangeSetBatch batch) {
        if (batch.scheduledJobs().isEmpty()) return;
        if (scheduledJobMapper == null) throw new IllegalStateException("ScheduledJobMapper is required");
        List<ScheduledJobEntity> entities = new ArrayList<>();
        int index = 0;
        for (var mutation : batch.scheduledJobs()) {
            var change = mutation.value();
            ScheduledJobEntity entity = new ScheduledJobEntity();
            // 确定性 ID 基于 ChangeSet LSN + 序号，保证 WAL replay 不创建重复调度任务
            long lsn = mutation.changeSet().getLsn() != null ? mutation.changeSet().getLsn() : 0L;
            entity.setId((lsn << 8) ^ index);
            entity.setJobType(change.jobType());
            entity.setPayloadJson(change.payloadJson());
            entity.setScheduledAt(change.scheduledAt());
            entity.setStatus(0);
            entity.setAttemptCount(0);
            entity.setMaxAttempts(change.maxAttempts());
            entities.add(entity);
            index++;
        }
        scheduledJobMapper.batchInsertIgnore(entities);
    }

    /** 方法说明：批量写入事件 Outbox；一个节点事件携带全部任务 ID，避免逐任务发送。 */
    private void applyEvents(ChangeSetBatch batch) {
        if (batch.events().isEmpty()) return;
        if (eventOutboxMapper == null) throw new IllegalStateException("EventOutboxMapper is required");
        List<EventOutboxEntity> entities = new ArrayList<>();
        int index = 0;
        for (var mutation : batch.events()) {
            ChangeSet changeSet = mutation.changeSet();
            EventChange event = mutation.value();
            EventOutboxEntity entity = new EventOutboxEntity();
            entity.setId((changeSet.getLsn() << 8) ^ index);
            entity.setInstanceId(event.instanceId());
            entity.setNodeId(event.nodeId());
            entity.setEventType(event.eventType());
            entity.setSubjectIdsJson(serializeJson(event.subjectIds()));
            entity.setPayloadJson(serializeJson(event.payload()));
            entity.setTriggerLsn(changeSet.getLsn());
            entity.setStatus(0);
            entities.add(entity);
            index++;
        }
        eventOutboxMapper.batchInsertIgnore(entities);
    }

    /** 方法说明：将事件载荷序列化为 Outbox JSON，失败时回滚整个 ChangeSet。 */
    private String serializeJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JacksonException error) {
            throw new IllegalStateException("Failed to serialize outbox JSON", error);
        }
    }

    /** 方法说明：批量写入异步激活意图（ASYNC 模式）；确定性 ID 基于 ChangeSet LSN + 序号，重放幂等。
     * 与事件 Outbox 同批落库但独立消费——意图是引擎内部工作项，不走外部消息通道。 */
    private void applyActivationIntents(ChangeSetBatch batch) {
        if (activationIntentMapper == null) {
            return;
        }
        List<ActivationIntentEntity> entities = new ArrayList<>();
        int index = 0;
        for (ChangeSet changeSet : batch.changeSets()) {
            for (ActivationIntent intent : changeSet.getActivationIntents()) {
                ActivationIntentEntity entity =
                        new ActivationIntentEntity();
                entity.setId((changeSet.getLsn() << 8) ^ index);
                entity.setInstanceId(intent.instanceId());
                entity.setTokenId(intent.tokenId());
                entity.setNodeKey(intent.nodeKey());
                entity.setBudget(intent.budget());
                entity.setStatus(0);
                entity.setAttemptCount(0);
                entities.add(entity);
                index++;
            }
        }
        if (!entities.isEmpty()) {
            activationIntentMapper.batchInsertIgnore(entities);
        }
    }

    /** 方法说明：把启动变量帧序列化为 process_instance JSON，失败时回滚整个批次。 */
    private String serializeVariables(Map<String, Object> variables) {
        if (objectMapper == null) {
            throw new IllegalStateException("ObjectMapper is required for startup variables");
        }
        try {
            return objectMapper.writeValueAsString(variables == null ? Map.of() : variables);
        } catch (JacksonException error) {
            throw new IllegalStateException("Failed to serialize startup variables", error);
        }
    }


    /** 方法说明：将控制面实例状态字符串转换为 process_instance 的 TINYINT 编码（统一映射）。 */
    private int statusCode(String status) {
        return InstanceStatusCodec.encode(status);
    }

    /** 方法说明：落库加签/转办关系；关系与新任务在同一事务内提交。 */
    private void applyTaskRelations(ChangeSetBatch batch) {
        if (batch.relations().isEmpty()) {
            return;
        }
        if (taskRelationMapper == null) {
            throw new IllegalStateException("TaskRelationMapper is required for task relation changes");
        }
        List<TaskRelationEntity> entities = new ArrayList<>();
        for (var mutation : batch.relations()) {
            var relation = mutation.value();
            TaskRelationEntity entity = new TaskRelationEntity();
            entity.setId(relation.relationId());
            entity.setInstanceId(mutation.changeSet().getInstanceId());
            entity.setNodeId(mutation.changeSet().getNodeId());
            entity.setParentTaskId(relation.parentTaskId());
            entity.setChildTaskId(relation.childTaskId());
            entity.setRelationType(relation.relationType());
            entity.setPosition(relation.position());
            entity.setStrategy(relation.strategy());
            entity.setRejectPolicy(relation.rejectPolicy());
            entity.setDecisionAssigneeId(relation.decisionAssigneeId());
            entities.add(entity);
        }
        taskRelationMapper.batchInsertIgnore(entities);
    }

    /** 方法说明：跨 ChangeSet 合并实例状态 CAS 为一次批量 SQL（CASE WHEN 多行更新）；
     * 实例终态时批量作废其剩余待办（同一事务收口）。语义与原逐条路径一致：
     * 任一行状态不匹配即整批回滚交给二分收敛。 */
    private void applyInstanceStatusChangesBatch(List<ChangeSet> flattened) {
        List<InstanceStatusMutation> mutations = new ArrayList<>();
        for (ChangeSet changeSet : flattened) {
            var change = changeSet.getInstanceStatusChange();
            if (change == null) {
                continue;
            }
            mutations.add(new InstanceStatusMutation(changeSet.getInstanceId(),
                    statusCode(change.oldStatus()), statusCode(change.newStatus())));
        }
        if (mutations.isEmpty()) {
            return;
        }
        if (workflowInstanceMapper == null) {
            throw new IllegalStateException("WorkflowInstanceMapper is required for instance status changes");
        }
        // 同批无重复实例时用单条 CASE WHEN 批量 CAS；有重复时逐条按序执行
        boolean hasDuplicates = false;
        if (mutations.size() > 1) {
            Set<Long> seenInstances = HashSet.newHashSet(mutations.size());
            for (InstanceStatusMutation mutation : mutations) {
                if (!seenInstances.add(mutation.instanceId())) {
                    hasDuplicates = true;
                    break;
                }
            }
        }
        if (!hasDuplicates) {
            int affected = workflowInstanceMapper.batchUpdateStatusesIfCurrent(mutations);
            if (affected != mutations.size()) {
                throw new OptimisticConflictException("instance status conflict in batch, affected=" + affected
                        + " expected=" + mutations.size());
            }
            List<Long> terminalInstances = new ArrayList<>();
            for (InstanceStatusMutation mutation : mutations) {
                if (mutation.newStatus() != 0) {
                    terminalInstances.add(mutation.instanceId());
                }
            }
            if (!terminalInstances.isEmpty()) {
                taskMapper.batchVoidPendingByInstances(terminalInstances);
            }
            return;
        }
        // 同批同一实例先终态又撤回复活时按序执行，避免同批重复 ID CASE WHEN 冲突
        for (InstanceStatusMutation mutation : mutations) {
            int affected = workflowInstanceMapper.batchUpdateStatusesIfCurrent(List.of(mutation));
            if (affected != 1) {
                throw new OptimisticConflictException("instance status conflict in batch, instanceId="
                        + mutation.instanceId());
            }
            if (mutation.newStatus() != 0) {
                taskMapper.batchVoidPendingByInstances(List.of(mutation.instanceId()));
            }
        }
    }

    /** 方法说明：实例状态批量 CAS 的单行载荷。 */
    private record InstanceStatusMutation(Long instanceId, Integer expectedStatus, Integer newStatus) {
    }

    /** 方法说明：节点终态批量 upsert 的单行载荷。 */
    private record NodeStatusMutation(Long nodeId, Long instanceId, String nodeDefKey, Integer status,
                                      Long lsn, LocalDateTime terminatedAt, Long expectedVersion,
                                      List<Long> freshTaskIds) {
    }

    /** 方法说明：批量作废待办任务的单行载荷（节点与其新激活任务排除集）。 */
    private record NodeVoidRequest(Long nodeId, List<Long> excludeIds) {
    }

    /** 方法说明：批量插入新任务，一条 SQL 写入全部 NewTask（顺带冗余填充 processDefId）。 */
    private void applyNewTasks(ChangeSetBatch batch) {
        if (batch.newTasks().isEmpty()) {
            return;
        }
        // 优先从 ChangeSet 内存快照解析 processDefId，缺失时再批量回查实例表
        Map<Long, Long> defIdByInstance = new HashMap<>();
        for (ChangeSet cs : batch.changeSets()) {
            Long instId = cs.getInstanceId();
            if (instId == null || defIdByInstance.containsKey(instId)) {
                continue;
            }
            Long resolved = resolveProcessDefIdFromChangeSet(cs);
            if (resolved != null) {
                defIdByInstance.put(instId, resolved);
            }
        }
        Set<Long> missingInstanceIds = new LinkedHashSet<>();
        for (ChangeSetBatch.TaskMutation mutation : batch.newTasks()) {
            Long instId = mutation.changeSet().getInstanceId();
            if (instId != null && !defIdByInstance.containsKey(instId)) {
                missingInstanceIds.add(instId);
            }
        }
        if (!missingInstanceIds.isEmpty() && workflowInstanceMapper != null) {
            List<ProcessInstanceEntity> rows = workflowInstanceMapper.findInstancesByIds(new ArrayList<>(missingInstanceIds));
            if (rows != null) {
                for (ProcessInstanceEntity row : rows) {
                    if (row.getId() != null && row.getProcessDefId() != null) {
                        defIdByInstance.putIfAbsent(row.getId(), row.getProcessDefId());
                    }
                }
            }
        }
        // 将 NewTask 映射为初始 PENDING/version=0 实体并一次批量插入
        List<TaskInstanceEntity> entities = new ArrayList<>(batch.newTasks().size());
        for (ChangeSetBatch.TaskMutation mutation : batch.newTasks()) {
            NewTask newTask = mutation.value();
            Long instId = mutation.changeSet().getInstanceId();
            TaskInstanceEntity entity = new TaskInstanceEntity();
            entity.setId(newTask.id());
            entity.setInstanceId(instId);
            entity.setProcessDefId(instId == null ? null : defIdByInstance.get(instId));
            entity.setNodeId(newTask.nodeId());
            entity.setAssigneeId(newTask.assigneeId());
            entity.setDelegatorId(newTask.delegatorId());
            entity.setDelegationRuleId(newTask.delegationRuleId());
            entity.setDelegationPeerTaskId(newTask.delegationPeerTaskId());
            entity.setStatus(0);
            entity.setVersion(0L);
            entities.add(entity);
        }
        taskMapper.batchInsert(entities);
        log.debug("跨 ChangeSet 批量插入任务 count={}", entities.size());
    }

    /** 方法说明：批量落库在途任务与新派生委托配对任务之间的互斥链接（基于实例租户子查询，无 ThreadLocal 依赖）。 */
    private void applyTaskPeerLinks(List<ChangeSet> flattened) {
        List<TaskInstanceMapper.PeerLinkUpdate> updates = new ArrayList<>();
        for (ChangeSet changeSet : flattened) {
            for (var link : changeSet.getTaskPeerLinkChanges()) {
                if (link.taskId() != null && link.peerTaskId() != null) {
                    updates.add(new TaskInstanceMapper.PeerLinkUpdate(
                            changeSet.getInstanceId(), link.taskId(), link.peerTaskId()));
                }
            }
        }
        if (!updates.isEmpty()) {
            taskMapper.batchUpdateDelegationPeerTaskIds(updates);
        }
    }

    /** 方法说明：从 ChangeSet 内存快照提取所属流程定义 ID（零 DB 查询）。 */
    private static Long resolveProcessDefIdFromChangeSet(ChangeSet changeSet) {
        if (changeSet.getInstanceStartChange() != null) {
            return changeSet.getInstanceStartChange().processDefId();
        }
        for (ExecutionToken token : changeSet.getTokenSnapshots()) {
            if (token.processDefId() != null) {
                return token.processDefId();
            }
        }
        return null;
    }

    /** 方法说明：跨 ChangeSet 合并任务状态 CAS 为一次批量 SQL（CASE WHEN 多行更新）；
     * 同批出现同一任务多次变更（如审批后立即撤回）时退化为按序逐条 CAS，避免版本冲突。 */
    private void applyTaskStatusChangesBatch(List<ChangeSet> flattened) {
        List<TaskStatusChange> changes = new ArrayList<>();
        for (ChangeSet changeSet : flattened) {
            changes.addAll(changeSet.getTaskChanges());
        }
        if (changes.isEmpty()) {
            return;
        }
        boolean hasDuplicates = false;
        if (changes.size() > 1) {
            Set<Long> seenTasks = HashSet.newHashSet(changes.size());
            for (TaskStatusChange change : changes) {
                if (!seenTasks.add(change.taskId())) {
                    hasDuplicates = true;
                    break;
                }
            }
        }
        if (!hasDuplicates) {
            int affected = taskMapper.updateStatusesIfVersionMatch(changes);
            if (affected != changes.size()) {
                throw new OptimisticConflictException("task version conflict in batch, affected=" + affected
                        + " expected=" + changes.size());
            }
            return;
        }
        for (TaskStatusChange change : changes) {
            int affected = taskMapper.updateStatusIfVersionMatch(
                    change.taskId(), change.newStatus(), change.expectedVersion());
            if (affected != 1) {
                throw new OptimisticConflictException("task version conflict in batch, taskId=" + change.taskId());
            }
        }
    }

    /** 方法说明：跨 ChangeSet 合并节点状态 upsert 为固定次数 SQL：
     * ① 批量 INSERT IGNORE（行不存在时以 expectedVersion 首次插入，幂等）；
     * ② 批量 CASE WHEN 乐观锁更新（版本不匹配即整批回滚二分收敛）；
     * ③ 仅对终态节点（status != 0）批量作废待办任务（撤回重开为 PENDING 时绝不作废任务）。
     * 同批出现同节点多次变更（如终态后立刻撤回重开）时按序逐条应用。 */
    private void applyNodeStatusChangesBatch(List<ChangeSet> flattened) {
        List<NodeStatusMutation> mutations = new ArrayList<>();
        LocalDateTime now = null;
        for (ChangeSet changeSet : flattened) {
            if (changeSet.getNodeStatusChanges().isEmpty()) {
                continue;
            }
            List<NewTask> newTasks = changeSet.getNewTasks();
            List<Long> freshTaskIds;
            if (newTasks.isEmpty()) {
                freshTaskIds = List.of();
            } else {
                freshTaskIds = new ArrayList<>(newTasks.size());
                for (NewTask item : newTasks) {
                    freshTaskIds.add(item.id());
                }
            }
            for (var change : changeSet.getNodeStatusChanges()) {
                Long nodeId = change.nodeId() == null ? changeSet.getNodeId() : change.nodeId();
                LocalDateTime terminatedAt;
                if (change.newStatus().code == 0) {
                    terminatedAt = null;
                } else {
                    if (now == null) {
                        now = LocalDateTime.now();
                    }
                    terminatedAt = now;
                }
                mutations.add(new NodeStatusMutation(nodeId, changeSet.getInstanceId(), change.nodeDefKey(),
                        change.newStatus().code, changeSet.getLsn(), terminatedAt, change.expectedVersion(),
                        freshTaskIds));
            }
        }
        if (mutations.isEmpty()) {
            return;
        }
        // 同批节点无重复时批量执行三条 SQL；存在重复变更时逐条按序应用
        boolean hasDuplicates = false;
        if (mutations.size() > 1) {
            Set<Long> seenNodes = HashSet.newHashSet(mutations.size());
            for (NodeStatusMutation mutation : mutations) {
                if (!seenNodes.add(mutation.nodeId())) {
                    hasDuplicates = true;
                    break;
                }
            }
        }
        if (!hasDuplicates) {
            nodeMapper.batchInsertStatusIgnore(mutations);
            int affected = nodeMapper.batchUpdateStatusesIfVersionMatch(mutations);
            if (affected != mutations.size()) {
                throw new OptimisticConflictException("node version conflict in batch, affected=" + affected
                        + " expected=" + mutations.size());
            }
            List<NodeVoidRequest> voids = new ArrayList<>();
            for (NodeStatusMutation m : mutations) {
                if (m.status() != null && m.status() != 0) {
                    voids.add(new NodeVoidRequest(m.nodeId(), m.freshTaskIds()));
                }
            }
            if (!voids.isEmpty()) {
                taskMapper.batchVoidPendingByNodesExcluding(voids);
            }
            return;
        }
        for (NodeStatusMutation m : mutations) {
            nodeMapper.batchInsertStatusIgnore(List.of(m));
            int affected = nodeMapper.batchUpdateStatusesIfVersionMatch(List.of(m));
            if (affected != 1) {
                throw new OptimisticConflictException("node version conflict in batch, nodeId=" + m.nodeId());
            }
            if (m.status() != null && m.status() != 0) {
                taskMapper.batchVoidPendingByNodesExcluding(List.of(new NodeVoidRequest(m.nodeId(), m.freshTaskIds())));
            }
        }
    }

    /**
     * 方法说明：跨 ChangeSet 按 forkTokenId 归并网关 fork 组变更，固定一次 upsert + 一次 delete。
     *
     * <p>同一批次可能出现 fork → 剔除 → 收敛 多个 ChangeSet。只保留每个 forkTokenId
     * 的最后一次动作：既避免同一行多次 SQL，也保证"收敛删除"优先于无意义的 upsert。
     * 跨批次顺序由 WAL/WriteBuffer 的同分片 FIFO 保证，不会旧值覆盖新值。</p>
     */
    private void applyForkGroups(List<ChangeSet> flattened) {
        Map<Long, ForkGroupEntity> upserts = new LinkedHashMap<>();
        Set<Long> removals = new LinkedHashSet<>();
        for (ChangeSet changeSet : flattened) {
            for (ForkGroupChange change : changeSet.getForkGroupChanges()) {
                upserts.put(change.forkTokenId(), ForkGroupEntity.from(change));
                removals.remove(change.forkTokenId());
            }
            for (ForkGroupRemoval removal : changeSet.getForkGroupRemovals()) {
                upserts.remove(removal.forkTokenId());
                removals.add(removal.forkTokenId());
            }
        }
        if (upserts.isEmpty() && removals.isEmpty()) {
            return;
        }
        ForkGroupMapper mapper = this.forkGroupMapper;
        if (mapper == null) {
            // 与 Token 快照一致：生产装配缺 Mapper 时直接失败，不能静默丢失恢复配额。
            throw new IllegalStateException("ForkGroupMapper is required for fork group changes");
        }
        if (!upserts.isEmpty()) {
            mapper.batchUpsert(new ArrayList<>(upserts.values()));
            log.debug("批量 upsert 网关 fork 组 count={}", upserts.size());
        }
        if (!removals.isEmpty()) {
            mapper.batchDeleteByForkTokenIds(new ArrayList<>(removals));
            log.debug("批量删除已收敛网关 fork 组 count={}", removals.size());
        }
    }

    /** 方法说明：跨 ChangeSet 合并 Join 到达插入为一次批量 SQL；同批混有到达与移除时按 ChangeSet 顺序应用防止先删后插。 */
    private void applyJoinArrivalsBatch(List<ChangeSet> flattened) {
        boolean hasInserts = false;
        boolean hasRemovals = false;
        for (ChangeSet changeSet : flattened) {
            if (!changeSet.getJoinArrivals().isEmpty()) {
                hasInserts = true;
            }
            if (!changeSet.getJoinArrivalRemovals().isEmpty()) {
                hasRemovals = true;
            }
        }
        if (!hasInserts && !hasRemovals) {
            return;
        }
        // 纯新增场景合并为一次批量 INSERT IGNORE
        if (!hasRemovals) {
            List<JoinArrivalEntity> inserts = new ArrayList<>();
            for (ChangeSet changeSet : flattened) {
                for (var arrival : changeSet.getJoinArrivals()) {
                    inserts.add(toJoinArrivalEntity(arrival));
                }
            }
            if (!inserts.isEmpty()) {
                joinArrivalMapper.batchInsertIgnore(inserts);
                log.debug("批量插入 Join 到达 count={}", inserts.size());
            }
            return;
        }
        // 同时存在新增与移除时按 ChangeSet 顺序逐批应用，保证先加后删的时序
        for (ChangeSet changeSet : flattened) {
            if (!changeSet.getJoinArrivals().isEmpty()) {
                List<JoinArrivalEntity> csInserts = new ArrayList<>(changeSet.getJoinArrivals().size());
                for (var arrival : changeSet.getJoinArrivals()) {
                    csInserts.add(toJoinArrivalEntity(arrival));
                }
                joinArrivalMapper.batchInsertIgnore(csInserts);
            }
            if (!changeSet.getJoinArrivalRemovals().isEmpty()) {
                for (var removal : changeSet.getJoinArrivalRemovals()) {
                    if (!removal.tokenIds().isEmpty()) {
                        joinArrivalMapper.batchDeleteByInstanceAndJoin(
                                removal.instanceId(), removal.joinNodeKey(), removal.tokenIds());
                    }
                }
            }
        }
    }

    /** 方法说明：将 Join 到达变更转换为持久化实体。 */
    private static JoinArrivalEntity toJoinArrivalEntity(com.workflow.changeset.JoinArrivalChange arrival) {
        JoinArrivalEntity entity = new JoinArrivalEntity();
        entity.setInstanceId(arrival.instanceId());
        entity.setJoinNodeKey(arrival.joinNodeKey());
        entity.setTokenId(arrival.tokenId());
        return entity;
    }

    /** 方法说明：分段计时工具：执行落库步骤并记录耗时（debug 级，单批超 300ms 时 warn 提示）。 */
    private void timed(String step, Runnable action) {
        long started = System.nanoTime();
        action.run();
        long elapsedMs = (System.nanoTime() - started) / 1_000_000;
        if (elapsedMs >= 5) {
            log.debug("Sink 步骤耗时 step={} elapsedMs={}", step, elapsedMs);
            if (elapsedMs >= 300) {
                log.warn("Sink 步骤耗时过长 step={} elapsedMs={}", step, elapsedMs);
            }
        }
    }

    /** 方法说明：批量插入审计日志，一条 SQL 写入全部 AuditEntry，序号按所属 ChangeSet 局部计数与查询叠加侧对齐。 */
    private void applyAuditEntries(ChangeSetBatch batch) {
        if (batch.audits().isEmpty()) {
            return;
        }
        List<AuditLogEntity> entities = new ArrayList<>();
        for (ChangeSet changeSet : batch.changeSets()) {
            List<AuditEntry> entries = changeSet.getAuditEntries();
            if (entries.isEmpty()) {
                continue;
            }
            int shard = ShardHash.shardOf(changeSet.getInstanceId(), Constants.SHARD_COUNT);
            for (int localIndex = 0; localIndex < entries.size(); localIndex++) {
                AuditEntry audit = entries.get(localIndex);
                AuditLogEntity entity = new AuditLogEntity();
                entity.setId(deterministicAuditId(changeSet, audit, localIndex, shard));
                entity.setInstanceId(changeSet.getInstanceId());
                entity.setNodeId(audit.nodeId());
                entity.setTaskId(audit.taskId());
                entity.setOperatorId(audit.operatorId() == null ? 0L : audit.operatorId());
                entity.setAction(audit.action());
                entity.setOpinion(audit.opinion());
                entity.setEffective(audit.effective());
                entity.setTraceId(changeSet.getTraceId() == null ? "" : changeSet.getTraceId());
                entity.setDelegatorId(audit.delegatorId());
                entity.setDelegationRuleId(audit.delegationRuleId());
                entities.add(entity);
            }
        }
        auditMapper.batchInsert(entities);
        log.debug("跨 ChangeSet 批量插入审计 count={}", entities.size());
    }

    /** 方法说明：按 WAL LSN 生成非负且单调的确定性审计 ID，保证同一 ChangeSet 重放不产生新审计行。 */
    private long deterministicAuditId(ChangeSet changeSet, AuditEntry audit, int index, int shard) {
        return AuditIdCodec.deterministicId(
                changeSet.getLsn(),
                changeSet.getInstanceId(),
                audit.nodeId(),
                audit.taskId(),
                audit.action(),
                audit.operatorId(),
                index);
    }

    /** 方法说明：将动作级撤回台账写入、RECALLED 标记与补偿激活状态更新随同事务落库。 */
    private void applyActionRecallRecords(List<ChangeSet> flattened) {
        // 展平台账插入、撤回 ID 与补偿激活 ID，并补齐缺失 actionLsn/createdAt
        List<ActionRecallRecordEntity> inserts = new ArrayList<>();
        List<Long> recalledIds = new ArrayList<>();
        List<Long> reactivatedIds = new ArrayList<>();
        for (ChangeSet changeSet : flattened) {
            long lsn = changeSet.getLsn() == null ? 0L : changeSet.getLsn();
            for (ActionRecallRecord raw : changeSet.getActionRecallRecords()) {
                ActionRecallRecord normalized = lsn > 0 && raw.actionLsn() <= 0
                        ? raw.withActionLsn(lsn)
                        : raw;
                ActionRecallRecordEntity entity = new ActionRecallRecordEntity();
                entity.setId(normalized.id());
                entity.setInstanceId(normalized.instanceId());
                entity.setTaskId(normalized.taskId());
                entity.setNodeId(normalized.nodeId());
                entity.setNodeDefKey(normalized.nodeDefKey());
                entity.setTokenId(normalized.tokenId());
                entity.setAction(normalized.action());
                entity.setOperatorId(normalized.operatorId() == null ? 0L : normalized.operatorId());
                entity.setStatus(normalized.status());
                entity.setActionLsn(normalized.actionLsn());
                entity.setCreatedAt(normalized.createdAt() == null ? LocalDateTime.now() : normalized.createdAt());
                entity.setPayloadJson(serializeJson(normalized));
                inserts.add(entity);
            }
            recalledIds.addAll(changeSet.getRecalledRecordIds());
            reactivatedIds.addAll(changeSet.getReactivatedRecordIds());
        }
        if (inserts.isEmpty() && recalledIds.isEmpty() && reactivatedIds.isEmpty()) {
            return;
        }
        ActionRecallRecordMapper mapper = this.actionRecallRecordMapper;
        if (mapper == null) {
            throw new IllegalStateException("ActionRecallRecordMapper is required for action recall record changes");
        }
        if (!inserts.isEmpty()) {
            mapper.batchInsertIgnore(inserts);
        }
        // 同批同一 ID 既撤回又激活时冲突，退化为按 ChangeSet 顺序逐条落库
        boolean hasOverlap = false;
        if (!recalledIds.isEmpty() && !reactivatedIds.isEmpty()) {
            Set<Long> recalledSet = new HashSet<>(recalledIds);
            for (Long reactivatedId : reactivatedIds) {
                if (recalledSet.contains(reactivatedId)) {
                    hasOverlap = true;
                    break;
                }
            }
        }
        if (hasOverlap) {
            // 同批次既包含撤回又包含补偿激活（同一 ID 的 RECALLED <-> ACTIVE 状态翻转），严格按 ChangeSet 顺序落库
            for (ChangeSet changeSet : flattened) {
                if (!changeSet.getRecalledRecordIds().isEmpty()) {
                    mapper.batchMarkRecalled(changeSet.getRecalledRecordIds());
                }
                if (!changeSet.getReactivatedRecordIds().isEmpty()) {
                    mapper.batchReactivateByIds(changeSet.getReactivatedRecordIds());
                }
            }
            return;
        }
        if (!recalledIds.isEmpty()) {
            mapper.batchMarkRecalled(recalledIds);
        }
        if (!reactivatedIds.isEmpty()) {
            mapper.batchReactivateByIds(reactivatedIds);
        }
    }

    /** 方法说明：将动态指派历史记录随同事务批量幂等落库（保留全量历史，读侧按 LSN/ID 最新生效）。 */
    private void applyNodeDesignations(List<ChangeSet> flattened) {
        List<NodeDesignationEntity> inserts = new ArrayList<>();
        LocalDateTime now = LocalDateTime.now();
        // ① 将本批 ChangeSet 中的全部动态指派变更展平为实体，triggerLsn 用于读侧按最新生效折叠
        for (ChangeSet changeSet : flattened) {
            long lsn = changeSet.getLsn() == null ? 0L : changeSet.getLsn();
            for (NodeDesignationChange change : changeSet.getNodeDesignationChanges()) {
                NodeDesignationEntity entity = new NodeDesignationEntity();
                entity.setId(change.id());
                entity.setInstanceId(change.instanceId() != null ? change.instanceId() : changeSet.getInstanceId());
                entity.setSourceNodeKey(change.sourceNodeKey());
                entity.setSourceTaskId(change.sourceTaskId());
                entity.setOperatorId(change.operatorId() == null ? 0L : change.operatorId());
                entity.setTargetNodeKey(change.targetNodeKey());
                entity.setDesignationType(change.designationType());
                entity.setValuesJson(serializeJson(change.values()));
                entity.setTriggerLsn(lsn);
                entity.setCreatedAt(now);
                inserts.add(entity);
            }
        }
        if (inserts.isEmpty()) {
            return;
        }
        NodeDesignationMapper mapper = this.nodeDesignationMapper;
        if (mapper == null) {
            throw new IllegalStateException("NodeDesignationMapper is required for node designation changes");
        }
        mapper.batchInsert(inserts);
    }

    /**
     * 方法说明：按严格因果顺序落库退回路由状态变更。
     * <p>顺序保证：同一 Token 先取消旧 ACTIVE 路由（cancelExistingOnToken），再插入新的 ACTIVE 记录，
     * 或对已有记录更新为 CONSUMED / CANCELED，确保嵌套直送与退回开始节点重提在同一事务内状态准确。</p>
     */
    private void applyReturnRouteStates(List<ChangeSet> flattened) {
        boolean hasAny = flattened.stream().anyMatch(cs -> !cs.getReturnRouteChanges().isEmpty());
        if (!hasAny) {
            return;
        }
        ReturnRouteStateMapper mapper = this.returnRouteStateMapper;
        if (mapper == null) {
            throw new IllegalStateException("ReturnRouteStateMapper is required for return route state changes");
        }
        LocalDateTime now = LocalDateTime.now();
        for (ChangeSet changeSet : flattened) {
            long lsn = changeSet.getLsn() == null ? 0L : changeSet.getLsn();
            for (ReturnRouteChange change : changeSet.getReturnRouteChanges()) {
                Long instanceId = change.instanceId() != null ? change.instanceId() : changeSet.getInstanceId();
                if (change.cancelExistingOnToken() && instanceId != null && change.tokenId() != null) {
                    mapper.cancelActiveByToken(instanceId, change.tokenId(), now);
                }
                if ("ACTIVE".equalsIgnoreCase(change.status()) && change.id() > 0L) {
                    ReturnRouteStateEntity entity = new ReturnRouteStateEntity();
                    entity.setId(change.id());
                    entity.setInstanceId(instanceId);
                    entity.setTokenId(change.tokenId());
                    entity.setReturnFromNodeKey(change.returnFromNodeKey());
                    entity.setReturnToNodeKey(change.returnToNodeKey());
                    entity.setReturnMode(change.returnMode());
                    entity.setAssigneeMode(change.assigneeMode() == null ? "CONFIGURED_ASSIGNEES" : change.assigneeMode());
                    entity.setStatus("ACTIVE");
                    entity.setTriggerLsn(lsn);
                    entity.setCreatedAt(now);
                    mapper.batchInsert(List.of(entity));
                } else if (change.id() > 0L && ("CONSUMED".equalsIgnoreCase(change.status())
                        || "CANCELED".equalsIgnoreCase(change.status()))) {
                    mapper.updateStatus(change.id(), change.status().toUpperCase(java.util.Locale.ROOT), now);
                }
            }
        }
    }

    /**
     * 方法说明：批量 upsert 流程变量；newValue 为空（撤回清除新增变量）时删除行；
     * 同一实例同一变量的重复版本按顺序单条应用。
     */
    private void applyFormVariables(ChangeSetBatch batch) {
        if (batch.variables().isEmpty()) {
            return;
        }
        List<ChangeSetBatch.VariableMutation> mutations = batch.variables();
        // 统计同实例同变量出现次数，区分可批量与需按序执行的变更
        Map<VariableIdentity, Integer> occurrences = new HashMap<>();
        for (ChangeSetBatch.VariableMutation mutation : mutations) {
            VariableIdentity identity = new VariableIdentity(
                    mutation.changeSet().getInstanceId(), mutation.value().key());
            occurrences.merge(identity, 1, Integer::sum);
        }

        // 无重复变量走批量 upsert/删除；重复变量按原顺序逐条执行以保证版本与最终值正确
        List<FormVariableEntity> batchEntities = new ArrayList<>(mutations.size());
        List<ChangeSetBatch.VariableMutation> sequentialDeletes = new ArrayList<>();
        List<ChangeSetBatch.VariableMutation> orderedConflicts = new ArrayList<>();
        for (ChangeSetBatch.VariableMutation mutation : mutations) {
            VariableIdentity identity = new VariableIdentity(
                    mutation.changeSet().getInstanceId(), mutation.value().key());
            if (occurrences.get(identity) == 1) {
                if (mutation.value().newValue() == null) {
                    sequentialDeletes.add(mutation);
                } else {
                    batchEntities.add(toFormVariableEntity(mutation));
                }
            } else {
                orderedConflicts.add(mutation);
            }
        }

        if (!batchEntities.isEmpty()) {
            variableMapper.batchUpsert(batchEntities);
        }
        for (ChangeSetBatch.VariableMutation deletion : sequentialDeletes) {
            variableMapper.deleteByInstanceAndKey(
                    deletion.changeSet().getInstanceId(), deletion.value().key());
        }
        for (ChangeSetBatch.VariableMutation mutation : orderedConflicts) {
            if (mutation.value().newValue() == null) {
                variableMapper.deleteByInstanceAndKey(
                        mutation.changeSet().getInstanceId(), mutation.value().key());
            } else {
                variableMapper.upsert(toFormVariableEntity(mutation));
            }
        }
        log.debug("跨 ChangeSet 批量处理变量 batchCount={} deleteCount={} orderedCount={}",
                batchEntities.size(), sequentialDeletes.size(), orderedConflicts.size());
    }

    /** 方法说明：将变量变更转换为带 CAS 目标版本的持久化实体。 */
    private FormVariableEntity toFormVariableEntity(ChangeSetBatch.VariableMutation mutation) {
        FormVariableChange variable = mutation.value();
        FormVariableEntity entity = new FormVariableEntity();
        entity.setInstanceId(mutation.changeSet().getInstanceId());
        entity.setVarKey(variable.key());
        entity.setVarValue(variable.newValue());
        entity.setVersion(variable.expectedVersion() == null ? 0L : variable.expectedVersion() + 1);
        entity.setExpectedVersion(variable.expectedVersion());
        return entity;
    }

    /** 方法说明：定义变量批次内的唯一键，避免不同实例的同名变量误判为冲突。 */
    private record VariableIdentity(Long instanceId, String key) {}

    /** 标记必须由 WriteBuffer 单独隔离处理的记录。 */
    public static class OptimisticConflictException extends RuntimeException {
        /** 方法说明：创建表示乐观锁冲突的异常，并保留冲突详情。 */
        public OptimisticConflictException(String message) {
            super(message);
        }
    }

    /**
     * 跨实例 businessKey 唯一键冲突异常：
     * <ul>
     *   <li>同步启动路径捕获后回查 DB winner 实例返回；</li>
     *   <li>异步 WriteBuffer 刷盘路径禁止按普通任务/节点 CAS 静默忽略，必须进入死信并触发本机幻影缓存补偿。</li>
     * </ul>
     */
    public static class BusinessKeyConflictException extends OptimisticConflictException {
        private final String businessKey;
        private final Long ownerInstanceId;
        private final Long rejectedInstanceId;

        /** 方法说明：创建携带冲突 businessKey、胜出实例与失败实例信息的唯一键冲突异常。 */
        public BusinessKeyConflictException(String businessKey,
                                            Long ownerInstanceId,
                                            Long rejectedInstanceId,
                                            String message) {
            super(message);
            this.businessKey = businessKey;
            this.ownerInstanceId = ownerInstanceId;
            this.rejectedInstanceId = rejectedInstanceId;
        }

        /** 方法说明：返回发生唯一键冲突的 businessKey。 */
        public String businessKey() {
            return businessKey;
        }

        /** 方法说明：返回实际持有该 businessKey 的胜出实例 ID。 */
        public Long ownerInstanceId() {
            return ownerInstanceId;
        }

        /** 方法说明：返回因冲突被拒绝的幻影实例 ID。 */
        public Long rejectedInstanceId() {
            return rejectedInstanceId;
        }
    }

    /** 方法说明：批量将 WAL 已确认的表单修订提升为 COMMITTED，并按单调 LSN 推进 form_data_head 指针。 */
    private void applyFormRevisions(List<ChangeSet> changeSets) {
        FormDataMapper mapper = this.formDataMapper;
        if (mapper == null) {
            return;
        }
        Set<Long> revisionIds = new LinkedHashSet<>();
        Map<Long, FormDataHeadEntity> headByInstance = new LinkedHashMap<>();
        for (ChangeSet cs : changeSets) {
            FormRevisionChange rev = cs.getFormRevisionChange();
            if (rev == null || rev.revisionId() == null) {
                continue;
            }
            Long instId = rev.instanceId() != null ? rev.instanceId() : cs.getInstanceId();
            if (instId == null) {
                continue;
            }
            revisionIds.add(rev.revisionId());
            long lsn = cs.getLsn() == null ? 0L : cs.getLsn();
            String tenant = (rev.tenantId() == null || rev.tenantId().isBlank())
                    ? com.workflow.tenant.TenantContext.LEGACY_TENANT : rev.tenantId();
            FormDataHeadEntity existing = headByInstance.get(instId);
            if (existing == null || lsn >= existing.getUpdatedLsn()) {
                headByInstance.put(instId, new FormDataHeadEntity(
                        instId, tenant, rev.formKey(), rev.formVersion(), rev.revisionId(), lsn));
            }
        }
        if (!revisionIds.isEmpty()) {
            mapper.batchCommitRevisions(new ArrayList<>(revisionIds));
        }
        if (!headByInstance.isEmpty()) {
            mapper.batchUpsertHeads(new ArrayList<>(headByInstance.values()));
        }
    }

    /** 方法说明：批量更新已升级实例的定义绑定与 pending_backfill_vars 清单。 */
    private void applyDefinitionRebinds(List<ChangeSet> changeSets) {
        if (workflowInstanceMapper == null) {
            return;
        }
        Map<Long, WorkflowInstanceMapper.RebindRow> latestByInstance = new LinkedHashMap<>();
        for (ChangeSet cs : changeSets) {
            com.workflow.changeset.InstanceDefinitionRebindChange rebind = cs.getDefinitionRebindChange();
            if (rebind == null) {
                continue;
            }
            Long instId = rebind.instanceId() != null ? rebind.instanceId() : cs.getInstanceId();
            if (instId == null || rebind.newProcessDefId() == null) {
                continue;
            }
            String pendingJson = rebind.pendingBackfillVars().isEmpty()
                    ? null : objectMapper.writeValueAsString(rebind.pendingBackfillVars());
            latestByInstance.put(instId, new WorkflowInstanceMapper.RebindRow(
                    instId, rebind.newProcessDefId(), rebind.newVersion(), pendingJson));
        }
        if (!latestByInstance.isEmpty()) {
            workflowInstanceMapper.batchRebindDefinitions(new ArrayList<>(latestByInstance.values()));
        }
    }
}
