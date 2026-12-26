/** 模块说明：实现基于 MyBatis 的流程实例控制面仓库（实例、当前节点、跳转记录）。 */
package com.workflow.instance;

import com.workflow.persistence.entity.CurrentNodeEntity;
import com.workflow.persistence.entity.NodeTransitionLogEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.TrajectorySummaryEntity;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import com.workflow.common.InstanceStatusCodec;
import com.workflow.writebuffer.MyBatisStorageSink;
import com.workflow.tenant.TenantContext;


/**
 * MyBatis-backed workflow instance repository.
 *
 * 依赖说明：
 * - 映射 process_instance / current_nodes / node_transition_log 三张表。
 * - 实例状态字符串与 DB TINYINT 编码互转，避免口径不一致。
 * - 变量帧使用 JSON 序列化，查询时还原为不可变 Map。
 */
public class MyBatisWorkflowInstanceRepository implements WorkflowInstanceRepository {
    private static final Logger log = LoggerFactory.getLogger(MyBatisWorkflowInstanceRepository.class);

    private final WorkflowInstanceMapper mapper;
    private final ObjectMapper objectMapper;

    /** 方法说明：注入 Mapper 和 JSON 映射器，创建数据库仓库适配。 */
    public MyBatisWorkflowInstanceRepository(WorkflowInstanceMapper mapper, ObjectMapper objectMapper) {
        if (mapper == null) {
            throw new IllegalArgumentException("mapper is required");
        }
        if (objectMapper == null) {
            throw new IllegalArgumentException("objectMapper is required");
        }
        this.mapper = mapper;
        this.objectMapper = objectMapper;
    }

    /** 方法说明：保存流程实例；相同实例重复保存时忽略（首次发起幂等）。 */
    @Override
    public void saveInstance(WorkflowInstanceView instance) {
        ProcessInstanceEntity entity = new ProcessInstanceEntity(
                instance.instanceId(),
                instance.processDefId(),
                instance.definitionVersion(),
                statusToCode(instance.status()),
                instance.startedBy(),
                writeVariables(instance.variables()),
                instance.startedAt(),
                instance.finishedAt());
        entity.setBusinessKey(instance.businessKey());
        entity.setSummaryTitle(instance.summaryTitle());
        entity.setTenantId(TenantContext.currentOrLegacy());
        entity.setParentProcessInstanceId(instance.parentProcessInstanceId());
        entity.setParentActivityId(instance.parentActivityId());
        entity.setSubProcessDepth(instance.subProcessDepth());
        mapper.insertInstance(entity);
        // 同步路径防重校验：insertInstance 采用 ON DUPLICATE KEY UPDATE id=id 兼容同实例重放；
        // 若携带 businessKey，必须回查主表确认归属当前 instanceId，防止跨实例同 key 冲突被静默忽略并产生孤儿子表。
        if (instance.businessKey() != null && !instance.businessKey().isBlank()) {
            Optional<ProcessInstanceEntity> persisted = mapper.findInstanceByBusinessKey(instance.businessKey());
            if (persisted.isPresent()
                    && persisted.get().getId() != null
                    && !persisted.get().getId().equals(instance.instanceId())) {
                Long ownerId = persisted.get().getId();
                throw new MyBatisStorageSink.BusinessKeyConflictException(
                        instance.businessKey(),
                        ownerId,
                        instance.instanceId(),
                        "businessKey conflict: businessKey=" + instance.businessKey()
                                + ", ownerInstanceId=" + ownerId
                                + ", rejectedInstanceId=" + instance.instanceId());
            }
        }
        log.debug("保存流程实例 instanceId={} status={}", instance.instanceId(), instance.status());
    }

    /** 方法说明：保存当前活动节点；同一节点重复激活时覆盖状态。 */
    @Override
    public void saveCurrentNode(CurrentNodeView currentNode) {
        CurrentNodeEntity entity = new CurrentNodeEntity(
                currentNode.instanceId(),
                currentNode.nodeId(),
                currentNode.nodeDefKey(),
                currentNode.status(),
                currentNode.activatedAt());
        mapper.insertCurrentNode(entity);
        log.debug("保存当前节点 instanceId={} nodeId={} nodeDefKey={} status={}",
                currentNode.instanceId(), currentNode.nodeId(), currentNode.nodeDefKey(), currentNode.status());
    }

    /** 方法说明：追加流程流转记录；缺失记录 ID 时拒绝写入，保证跳转日志可追溯。 */
    @Override
    public void appendRecord(WorkflowRecordView record) {
        if (record.recordId() == null) {
            throw new IllegalArgumentException("recordId is required for transition log");
        }
        NodeTransitionLogEntity entity = new NodeTransitionLogEntity(
                record.recordId(),
                record.instanceId(),
                record.fromNodeDefKey(),
                record.toNodeDefKey(),
                record.transitionType(),
                record.triggerLsn(),
                record.occurredAt());
        mapper.insertTransitionLog(entity);
        log.debug("追加流转记录 instanceId={} from={} to={} lsn={}",
                record.instanceId(), record.fromNodeDefKey(), record.toNodeDefKey(), record.triggerLsn());
    }

    /** 方法说明：按实例 ID 查询实例详情，还原变量帧和状态字符串。 */
    @Override
    public Optional<WorkflowInstanceView> findById(Long instanceId) {
        return mapper.findInstanceById(instanceId)
                .map(this::toView);
    }

    /** 方法说明：按业务幂等键查询已创建的流程实例，防止重复发起。 */
    @Override
    public Optional<WorkflowInstanceView> findByBusinessKey(String businessKey) {
        if (businessKey == null || businessKey.isBlank()) {
            return Optional.empty();
        }
        return mapper.findInstanceByBusinessKey(businessKey)
                .map(this::toView);
    }

    @Override
    /** 方法说明：按流程定义查询实例列表并映射为轻量控制台视图。 */
    public List<WorkflowInstanceView> findByProcessDefId(Long processDefId) {
        return mapper.findInstancesByProcessDefId(processDefId).stream()
                .map(this::toView)
                .toList();
    }

    @Override
    /** 方法说明：按父流程实例查询全部子流程实例并映射为视图，供执行轨迹追踪。 */
    public List<WorkflowInstanceView> findChildrenByParent(Long parentInstanceId) {
        return mapper.findInstancesByParent(parentInstanceId).stream()
                .map(this::toView)
                .toList();
    }

    /** 方法说明：按实例 ID 查询当前活动节点列表。 */
    @Override
    public List<CurrentNodeView> findCurrentNodes(Long instanceId) {
        return mapper.findCurrentNodes(instanceId).stream()
                .map(entity -> new CurrentNodeView(
                        entity.getInstanceId(),
                        entity.getNodeId(),
                        entity.getNodeDefKey(),
                        entity.getStatus(),
                        entity.getActivatedAt()))
                .toList();
    }

    /** 方法说明：按实例 ID 查询流转记录列表。 */
    @Override
    public List<WorkflowRecordView> findRecords(Long instanceId) {
        return mapper.findTransitionLogs(instanceId).stream()
                .map(entity -> new WorkflowRecordView(
                        entity.getId(),
                        entity.getInstanceId(),
                        entity.getFromNodeDefKey(),
                        entity.getToNodeDefKey(),
                        entity.getTransitionType(),
                        entity.getTriggerLsn(),
                        entity.getOccurredAt()))
                .toList();
    }

    /** 方法说明：查询流程定义最近实例的边流转聚合。 */
    @Override
    public List<DefinitionTrajectoryView.EdgeVisit> findTrajectoryEdges(Long processDefId, int instanceLimit) {
        return mapper.findTrajectoryEdges(processDefId, instanceLimit).stream()
                .map(entity -> new DefinitionTrajectoryView.EdgeVisit(
                        entity.getFromNodeDefKey(),
                        entity.getToNodeDefKey(),
                        entity.getTraversalCount()))
                .toList();
    }

    /** 方法说明：查询流程定义最近实例的轨迹摘要。 */
    @Override
    public DefinitionTrajectoryView.Summary findTrajectorySummary(Long processDefId, int instanceLimit) {
        TrajectorySummaryEntity row = mapper.findTrajectorySummary(processDefId, instanceLimit);
        if (row == null) {
            return DefinitionTrajectoryView.Summary.empty();
        }
        return new DefinitionTrajectoryView.Summary(
                row.getInstanceCount(),
                row.getTotalTransitions(),
                row.getFirstOccurredAt(),
                row.getLastOccurredAt());
    }

    /** 方法说明：将数据库实例实体还原为不可变查询视图。 */
    private WorkflowInstanceView toView(ProcessInstanceEntity entity) {
        return new WorkflowInstanceView(
                entity.getId(),
                entity.getProcessDefId(),
                entity.getProcessDefVersion(),
                null,
                codeToStatus(entity.getStatus()),
                entity.getStartedBy(),
                readVariables(entity.getVariablesJson()),
                entity.getStartedAt(),
                entity.getFinishedAt(),
                entity.getParentProcessInstanceId(),
                entity.getParentActivityId(),
                entity.getSubProcessDepth() == null ? 0 : entity.getSubProcessDepth(),
                entity.getBusinessKey(),
                entity.getSummaryTitle(),
                List.of(),
                readPendingBackfill(entity.getPendingBackfillVars()));
    }

    /** 方法说明：反序列化待补录变量 JSON 数组，空值或异常时返回空列表。 */
    private List<String> readPendingBackfill(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        try {
            return List.copyOf(objectMapper.readValue(raw, new TypeReference<List<String>>() {
            }));
        } catch (JacksonException error) {
            log.warn("解析 pending_backfill_vars 失败，按空列表处理", error);
            return List.of();
        }
    }

    /** 方法说明：将状态字符串编码为数据库 TINYINT（统一映射，保留 CANCELED/REJECTED 语义）。 */
    private Integer statusToCode(String status) {
        return InstanceStatusCodec.encode(status);
    }

    /** 方法说明：将数据库 TINYINT 还原为状态字符串（统一映射）。 */
    private String codeToStatus(Integer code) {
        return InstanceStatusCodec.decode(code);
    }

    /** 方法说明：序列化变量帧为 JSON，失败时拒绝写入。 */
    private String writeVariables(Map<String, Object> variables) {
        try {
            return objectMapper.writeValueAsString(variables == null ? Map.of() : variables);
        } catch (JacksonException error) {
            throw new IllegalStateException("Failed to serialize instance variables", error);
        }
    }

    /** 方法说明：反序列化变量 JSON，坏数据按空帧处理并记录日志。 */
    private Map<String, Object> readVariables(String raw) {
        if (raw == null || raw.isBlank()) {
            return Map.of();
        }
        try {
            return Map.copyOf(objectMapper.readValue(raw, new TypeReference<Map<String, Object>>() {
            }));
        } catch (JacksonException error) {
            log.warn("流程实例变量 JSON 解析失败，按空帧处理 instanceId={}", raw, error);
            return Map.of();
        }
    }
}
