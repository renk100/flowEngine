/** 模块说明：提供测试用内存仓库工厂方法，仅在测试范围可用。 */
package com.workflow;

import com.workflow.api.dto.ApiResponse;
import com.workflow.changeset.ChangeSet;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.infra.idempotent.IdempotencyRecord;
import com.workflow.infra.idempotent.IdempotencyStatus;
import com.workflow.infra.idempotent.IdempotencyStore;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.instance.WorkflowRecordView;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.resolver.RouteIndex;
import com.workflow.resolver.RouteInfo;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.wal.WalEntry;
import com.workflow.wal.WalRepository;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 测试用内存仓库工厂，提供所有 Repository 接口的简单内存实现。
 * 仅存在于 src/test，不进入生产代码。
 */
public final class TestDoubles {
    private TestDoubles() {}

    /** 方法说明：创建内存 Token 仓库。 */
    public static ExecutionTokenRepository executionTokenRepository() {
        return new ExecutionTokenRepository() {
            private final Map<Long, StoredExecutionToken> byId = new ConcurrentHashMap<>();
            private final Map<Long, List<StoredExecutionToken>> byInstance = new ConcurrentHashMap<>();

            @Override
            public void save(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
                long lsn = Math.max(lastAppliedLsn, 0);
                StoredExecutionToken stored = new StoredExecutionToken(
                        instanceId != null ? instanceId : 1L, lsn, token);
                byId.put(token.tokenId(), stored);
                List<StoredExecutionToken> list = byInstance.computeIfAbsent(instanceId, k -> new CopyOnWriteArrayList<>());
                list.removeIf(s -> s.token().tokenId() == token.tokenId());
                list.add(stored);
            }

            @Override
            public synchronized boolean saveIfNewer(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
                StoredExecutionToken existing = byId.get(token.tokenId());
                if (existing != null && lastAppliedLsn <= existing.lastAppliedLsn()) {
                    return false;
                }
                save(instanceId, lastAppliedLsn, token);
                return true;
            }

            @Override
            public Optional<StoredExecutionToken> findById(Long tokenId) {
                return Optional.ofNullable(byId.get(tokenId));
            }

            @Override
            public List<StoredExecutionToken> findByInstanceId(Long instanceId) {
                return List.copyOf(byInstance.getOrDefault(instanceId, List.of()));
            }
        };
    }

    /** 方法说明：创建内存流程实例仓库。 */
    public static WorkflowInstanceRepository workflowInstanceRepository() {
        return new WorkflowInstanceRepository() {
            private final Map<Long, WorkflowInstanceView> instances = new ConcurrentHashMap<>();
            private final Map<String, WorkflowInstanceView> byBusinessKey = new ConcurrentHashMap<>();
            private final Map<Long, List<CurrentNodeView>> nodes = new ConcurrentHashMap<>();
            private final Map<Long, List<WorkflowRecordView>> records = new ConcurrentHashMap<>();

            @Override public void saveInstance(WorkflowInstanceView instance) {
                instances.put(instance.instanceId(), instance);
                if (instance.businessKey() != null && !instance.businessKey().isBlank()) {
                    byBusinessKey.putIfAbsent(instance.businessKey(), instance);
                }
            }
            @Override public void saveCurrentNode(CurrentNodeView currentNode) {
                nodes.computeIfAbsent(currentNode.instanceId(), k -> new CopyOnWriteArrayList<>())
                     .removeIf(n -> n.nodeId() != null && n.nodeId().equals(currentNode.nodeId()));
                nodes.get(currentNode.instanceId()).add(currentNode);
            }
            @Override public void appendRecord(WorkflowRecordView record) {
                records.computeIfAbsent(record.instanceId(), k -> new CopyOnWriteArrayList<>()).add(record);
            }
            @Override public Optional<WorkflowInstanceView> findById(Long instanceId) { return Optional.ofNullable(instances.get(instanceId)); }
            @Override public Optional<WorkflowInstanceView> findByBusinessKey(String businessKey) {
                return businessKey == null ? Optional.empty() : Optional.ofNullable(byBusinessKey.get(businessKey));
            }
            @Override public List<CurrentNodeView> findCurrentNodes(Long instanceId) {
                return nodes.getOrDefault(instanceId, List.of()).stream()
                        .sorted(Comparator.comparing(n -> n.nodeId() == null ? 0 : n.nodeId())).toList();
            }
            @Override public List<WorkflowRecordView> findRecords(Long instanceId) {
                return records.getOrDefault(instanceId, List.of()).stream()
                        .sorted(Comparator.comparingLong(WorkflowRecordView::recordId)).toList();
            }
        };
    }

    /** 方法说明：创建内存 WAL 仓库。 */
    public static WalRepository walRepository() {
        return new WalRepository() {
            private final AtomicLong seq = new AtomicLong();
            private final List<WalEntry> entries = Collections.synchronizedList(new ArrayList<>());

            @Override
            public List<Long> appendBatch(int shardKey, List<ChangeSet> batch) {
                List<Long> lsns = new ArrayList<>(batch.size());
                for (ChangeSet cs : batch) {
                    long l = seq.incrementAndGet();
                    cs.setLsn(l);
                    cs.freeze();
                    entries.add(new WalEntry(l, shardKey, cs, Instant.now()));
                    lsns.add(l);
                }
                return lsns;
            }

            @Override
            public List<WalEntry> selectUnflushedSinceLsn(int shardKey, long sinceLsn) {
                return entries.stream()
                        .filter(entry -> entry.shardKey() == shardKey)
                        .filter(entry -> entry.lsn() > sinceLsn)
                        .sorted(java.util.Comparator.comparingLong(WalEntry::lsn))
                        .toList();
            }
        };
    }


    /** 方法说明：创建内存路由索引。 */
    public static RouteIndex routeIndex() {
        return new RouteIndex() {
            private final Map<Long, RouteInfo> taskRoutes = new ConcurrentHashMap<>();
            private final Map<Long, List<Long>> activeNodes = new ConcurrentHashMap<>();

            @Override public Optional<RouteInfo> getTaskRoute(Long taskId) { return Optional.ofNullable(taskRoutes.get(taskId)); }
            @Override public void putTaskRoute(Long taskId, RouteInfo routeInfo) { taskRoutes.put(taskId, routeInfo); }
            @Override public List<Long> getActiveNodes(Long instanceId) { return List.copyOf(activeNodes.getOrDefault(instanceId, List.of())); }
            @Override public void putActiveNode(Long instanceId, Long nodeId) { activeNodes.computeIfAbsent(instanceId, k -> new CopyOnWriteArrayList<>()).add(nodeId); }
            @Override public void removeActiveNode(Long instanceId, Long nodeId) {
                List<Long> list = activeNodes.get(instanceId);
                if (list != null) list.remove(nodeId);
            }
            @Override public void clearActiveNodes(Long instanceId) { activeNodes.remove(instanceId); }
            @Override public void removeTaskRoute(Long taskId) { if (taskId != null) taskRoutes.remove(taskId); }
            @Override public void clearInstanceRoutes(Long instanceId) {
                if (instanceId != null) {
                    taskRoutes.entrySet().removeIf(entry -> instanceId.equals(entry.getValue().instanceId()));
                    activeNodes.remove(instanceId);
                }
            }
        };
    }

    /** 方法说明：创建内存幂等存储。 */
    public static IdempotencyStore idempotencyStore() {
        return new IdempotencyStore() {
            private final Map<String, IdempotencyRecord> records = new ConcurrentHashMap<>();

            @Override public Optional<IdempotencyRecord> get(String commandId) { return Optional.ofNullable(records.get(commandId)); }
            @Override public boolean putProcessingIfAbsent(String commandId, String payloadHash, Duration ttl) {
                return records.putIfAbsent(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.PROCESSING, null)) == null;
            }
            @Override public void markSucceeded(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl) {
                records.put(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.SUCCEEDED, response));
            }
            @Override public void markFailed(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl) {
                records.put(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.FAILED, response));
            }
            @Override public void delete(String commandId) { records.remove(commandId); }
        };
    }

    /** 方法说明：创建内存流程定义仓库。 */
    public static ProcessDefinitionRepository processDefinitionRepository() {
        return new ProcessDefinitionRepository() {
            private final Map<Long, ProcessDefinitionEntity> byId = new ConcurrentHashMap<>();

            @Override public void save(ProcessDefinitionEntity entity) { byId.put(entity.getId(), entity); }
            @Override public Optional<ProcessDefinitionEntity> findById(Long id) { return Optional.ofNullable(byId.get(id)); }
            @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) {
                return byId.values().stream().filter(e -> e.getKeyName().equals(keyName) && e.getVersion() == version).findFirst();
            }
            @Override public List<ProcessDefinitionEntity> findAll() { return new ArrayList<>(byId.values()); }
            @Override public int getNextVersion(String keyName) {
                return byId.values().stream().filter(e -> e.getKeyName().equals(keyName))
                        .mapToInt(ProcessDefinitionEntity::getVersion).max().orElse(0) + 1;
            }
        };
    }
}
