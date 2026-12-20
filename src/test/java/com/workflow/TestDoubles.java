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
    /** 方法说明：私有构造器，禁止实例化内存仓库工厂。 */
    private TestDoubles() {}

    /** 方法说明：创建内存 Token 仓库。 */
    public static ExecutionTokenRepository executionTokenRepository() {
        return new ExecutionTokenRepository() {
            private final Map<Long, StoredExecutionToken> byId = new ConcurrentHashMap<>();
            private final Map<Long, List<StoredExecutionToken>> byInstance = new ConcurrentHashMap<>();

            @Override
            /** 方法说明：保存 Token 快照并按实例去重追加。 */
            public void save(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
                long lsn = Math.max(lastAppliedLsn, 0);
                StoredExecutionToken stored = new StoredExecutionToken(
                        instanceId != null ? instanceId : 1L, lsn, token, java.time.LocalDateTime.now());
                byId.put(token.tokenId(), stored);
                List<StoredExecutionToken> list = byInstance.computeIfAbsent(instanceId, k -> new CopyOnWriteArrayList<>());
                list.removeIf(s -> s.token().tokenId() == token.tokenId());
                list.add(stored);
            }

            @Override
            /** 方法说明：仅当 LSN 更新时保存 Token 快照。 */
            public synchronized boolean saveIfNewer(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
                StoredExecutionToken existing = byId.get(token.tokenId());
                if (existing != null && lastAppliedLsn <= existing.lastAppliedLsn()) {
                    return false;
                }
                save(instanceId, lastAppliedLsn, token);
                return true;
            }

            @Override
            /** 方法说明：按 Token ID 查询 Token 快照。 */
            public Optional<StoredExecutionToken> findById(Long tokenId) {
                return Optional.ofNullable(byId.get(tokenId));
            }

            @Override
            /** 方法说明：按实例查询全部 Token 快照。 */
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

            /** 方法说明：保存实例视图并登记业务键索引。 */
            @Override public void saveInstance(WorkflowInstanceView instance) {
                instances.put(instance.instanceId(), instance);
                if (instance.businessKey() != null && !instance.businessKey().isBlank()) {
                    byBusinessKey.putIfAbsent(instance.businessKey(), instance);
                }
            }
            /** 方法说明：保存实例当前节点并按节点 ID 去重。 */
            @Override public void saveCurrentNode(CurrentNodeView currentNode) {
                nodes.computeIfAbsent(currentNode.instanceId(), k -> new CopyOnWriteArrayList<>())
                     .removeIf(n -> n.nodeId() != null && n.nodeId().equals(currentNode.nodeId()));
                nodes.get(currentNode.instanceId()).add(currentNode);
            }
            /** 方法说明：追加实例流转记录到内存列表。 */
            @Override public void appendRecord(WorkflowRecordView record) {
                records.computeIfAbsent(record.instanceId(), k -> new CopyOnWriteArrayList<>()).add(record);
            }
            /** 方法说明：按实例 ID 查询实例视图。 */
            @Override public Optional<WorkflowInstanceView> findById(Long instanceId) { return Optional.ofNullable(instances.get(instanceId)); }
            /** 方法说明：按业务键查询实例视图。 */
            @Override public Optional<WorkflowInstanceView> findByBusinessKey(String businessKey) {
                return businessKey == null ? Optional.empty() : Optional.ofNullable(byBusinessKey.get(businessKey));
            }
            /** 方法说明：按节点 ID 排序返回实例当前节点。 */
            @Override public List<CurrentNodeView> findCurrentNodes(Long instanceId) {
                return nodes.getOrDefault(instanceId, List.of()).stream()
                        .sorted(Comparator.comparing(n -> n.nodeId() == null ? 0 : n.nodeId())).toList();
            }
            /** 方法说明：按记录 ID 排序返回实例流转记录。 */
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
            /** 方法说明：按顺序追加变更集并分配 LSN，同时冻结变更集。 */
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
            /** 方法说明：按分片和起始 LSN 过滤、排序返回未刷盘 WAL 日志。 */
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

            /** 方法说明：按任务 ID 查询内存路由信息。 */
            @Override public Optional<RouteInfo> getTaskRoute(Long taskId) { return Optional.ofNullable(taskRoutes.get(taskId)); }
            /** 方法说明：写入任务路由信息到内存映射。 */
            @Override public void putTaskRoute(Long taskId, RouteInfo routeInfo) { taskRoutes.put(taskId, routeInfo); }
            /** 方法说明：返回实例活动节点列表的不可变副本。 */
            @Override public List<Long> getActiveNodes(Long instanceId) { return List.copyOf(activeNodes.getOrDefault(instanceId, List.of())); }
            /** 方法说明：向实例活动节点列表追加节点。 */
            @Override public void putActiveNode(Long instanceId, Long nodeId) { activeNodes.computeIfAbsent(instanceId, k -> new CopyOnWriteArrayList<>()).add(nodeId); }
            /** 方法说明：从实例活动节点列表移除指定节点。 */
            @Override public void removeActiveNode(Long instanceId, Long nodeId) {
                List<Long> list = activeNodes.get(instanceId);
                if (list != null) list.remove(nodeId);
            }
            /** 方法说明：清空实例的活动节点列表。 */
            @Override public void clearActiveNodes(Long instanceId) { activeNodes.remove(instanceId); }
            /** 方法说明：任务 ID 非空时移除任务路由。 */
            @Override public void removeTaskRoute(Long taskId) { if (taskId != null) taskRoutes.remove(taskId); }
            /** 方法说明：清理实例下全部任务路由与活动节点。 */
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

            /** 方法说明：按命令 ID 查询幂等记录。 */
            @Override public Optional<IdempotencyRecord> get(String commandId) { return Optional.ofNullable(records.get(commandId)); }
            /** 方法说明：不存在时写入 PROCESSING 幂等记录，已存在返回 false。 */
            @Override public boolean putProcessingIfAbsent(String commandId, String payloadHash, Duration ttl) {
                return records.putIfAbsent(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.PROCESSING, null)) == null;
            }
            /** 方法说明：将幂等记录标记为 SUCCEEDED 并保存响应。 */
            @Override public void markSucceeded(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl) {
                records.put(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.SUCCEEDED, response));
            }
            /** 方法说明：将幂等记录标记为 FAILED 并保存响应。 */
            @Override public void markFailed(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl) {
                records.put(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.FAILED, response));
            }
            /** 方法说明：按命令 ID 删除幂等记录。 */
            @Override public void delete(String commandId) { records.remove(commandId); }
        };
    }

    /** 方法说明：创建内存流程定义仓库。 */
    public static ProcessDefinitionRepository processDefinitionRepository() {
        return new ProcessDefinitionRepository() {
            private final Map<Long, ProcessDefinitionEntity> byId = new ConcurrentHashMap<>();

            /** 方法说明：保存流程定义实体到内存映射。 */
            @Override public void save(ProcessDefinitionEntity entity) { byId.put(entity.getId(), entity); }
            /** 方法说明：按流程定义 ID 查询实体。 */
            @Override public Optional<ProcessDefinitionEntity> findById(Long id) { return Optional.ofNullable(byId.get(id)); }
            /** 方法说明：按流程 key 与版本查找流程定义。 */
            @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) {
                return byId.values().stream().filter(e -> e.getKeyName().equals(keyName) && e.getVersion() == version).findFirst();
            }
            /** 方法说明：返回启用流程定义列表（与启动引导查询口径一致）。 */
            @Override public List<ProcessDefinitionEntity> findAll() {
                return byId.values().stream().filter(e -> e.getStatus() == 1).toList();
            }
            /** 方法说明：切换流程定义启用状态，已归档版本不可修改。 */
            @Override public boolean updateStatus(Long id, int status) {
                ProcessDefinitionEntity entity = byId.get(id);
                if (entity == null || entity.getStatus() == 2) return false;
                entity.setStatus(status);
                return true;
            }
            /** 方法说明：归档删除流程定义版本（仅未删除版本可归档）。 */
            @Override public boolean archive(Long id) {
                ProcessDefinitionEntity entity = byId.get(id);
                if (entity == null || entity.getStatus() == 2) return false;
                entity.setStatus(2);
                return true;
            }
            /** 方法说明：列表摘要查询返回未删除定义（含已停用版本）。 */
            @Override public List<ProcessDefinitionEntity> findAllSummaries() {
                return byId.values().stream().filter(e -> e.getStatus() != 2).toList();
            }
            /** 方法说明：按流程 key 计算最大版本号加一。 */
            @Override public int getNextVersion(String keyName) {
                return byId.values().stream().filter(e -> e.getKeyName().equals(keyName))
                        .mapToInt(ProcessDefinitionEntity::getVersion).max().orElse(0) + 1;
            }
        };
    }
}
