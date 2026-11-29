/**
 * 模块说明：管理有界实例级 NodeState Holder，避免无界缓存导致高并发内存膨胀。
 */
package com.workflow.runtime.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.runtime.node.RouteTableReader;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.state.NodeStateRepository;

import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.Optional;
import com.workflow.common.NodeIdCodec;

/**
 * Caffeine 有界本地缓存。
 * 淘汰只影响性能，不影响正确性；未命中时由 NodeStateRepository + WAL 重新恢复。
 */
public final class NodeStateContainerManager {
    /**
     * Caffeine 负责并发读、访问频率维护和有界淘汰，避免手写 LRU 在每次命中时
     * 向无界访问队列追加记录。淘汰只影响命中率，未命中仍由 hydrator 从 DB/WAL 恢复。
     */
    private final Cache<Long, InstanceStateHolder> holders;
    private final NodeStateHydrator hydrator;

    /**
     * 方法说明：创建有界实例 Holder 管理器。
     */
    public NodeStateContainerManager(int maxInstances) {
        this(maxInstances, null, null);
    }

    /**
     * 方法说明：创建带数据库基线和待刷盘变更追平能力的 Holder 管理器。
     */
    public NodeStateContainerManager(int maxInstances, NodeStateRepository repository,
                                     PendingChangeStore pendingChangeStore) {
        if (maxInstances <= 0) {
            throw new IllegalArgumentException("maxInstances must be positive");
        }
        this.holders = Caffeine.newBuilder()
                .maximumSize(maxInstances)
                .build();
        this.hydrator = new NodeStateHydrator(repository, pendingChangeStore);
    }

    /**
     * 方法说明：读取实例节点状态，命中后返回副本。
     */
    public Optional<NodeState> get(Long instanceId, Long nodeId) {
        InstanceStateHolder holder = holders.getIfPresent(instanceId);
        if (holder == null) {
            return Optional.empty();
        }
        return holder.get(nodeId).map(NodeStateHolder::copyState);
    }

    /**
     * 方法说明：命中 Holder 或执行一次数据库基线 + WAL 增量的懒重构。
     */
    public NodeState getOrHydrate(Long instanceId, Long nodeId, String nodeDefKey) {
        return get(instanceId, nodeId).orElseGet(() ->
                hydrator.hydrate(instanceId, nodeId, nodeDefKey));
    }

    /**
     * 方法说明：发布 WAL 已确认的节点状态并刷新实例缓存访问热度。
     */
    public void publish(NodeState state) {
        publish(state, 0L);
    }

    /**
     * 方法说明：发布带 WAL LSN 的节点状态，建立 Holder 级恢复追平位置。
     */
    public void publish(NodeState state, long lsn) {
        if (lsn > 0L) {
            state.advanceLsn(lsn);
        }
        Long instanceId = state.getInstanceId();
        InstanceStateHolder holder = holders.get(instanceId, InstanceStateHolder::new);
        holder.publish(state);
    }

    /**
     * 方法说明：发布实例控制面状态，供终态命令快速拒绝使用。
     */
    public void publishStatus(Long instanceId, String status) {
        InstanceStateHolder holder = holders.get(instanceId, InstanceStateHolder::new);
        holder.publishStatus(status);
    }

    /**
     * 方法说明：读取本地 Holder 中已确认的实例状态。
     */
    public Optional<String> status(Long instanceId) {
        return Optional.ofNullable(holders.getIfPresent(instanceId)).flatMap(InstanceStateHolder::status);
    }

    /**
     * 方法说明：读取实例 COW 快照，命中后查询线程无需访问可变 Holder。
     */
    public Optional<InstanceStateSnapshot> snapshot(Long instanceId) {
        return Optional.ofNullable(holders.getIfPresent(instanceId)).map(InstanceStateHolder::snapshot);
    }

    /**
     * 方法说明：清理实例全部节点状态，供实例终态或运维回收使用。
     */
    public void evict(Long instanceId) {
        holders.invalidate(instanceId);
    }

    /**
     * 方法说明：把当前节点沿转移表可达的后续节点以占位状态预注册进 Holder。
     * <p>
     * 重要不变式：仅可在全新发起的流程实例（确定数据库 {@code node_aggregate} 尚无任何持久化行）上调用；
     * 严禁在已有历史持久化记录的续跑/重入/撤回恢复实例上调用，否则会以 {@code version=0} 占位覆盖 DB 中已有的
     * 节点版本号（如曾被作废 {@code VOIDED} 或回退重入的节点），导致后续落库触发乐观锁冲突。
     */
    public void preRegisterReachable(long instanceId, long tokenId, String currentNodeKey,
                                     CompiledDefinition definition, int maxDepth) {
        if (definition == null
                || currentNodeKey == null
                || currentNodeKey.isBlank()
                || maxDepth <= 0) {
            return;
        }
        ArrayDeque<String> queue = new ArrayDeque<>();
        ArrayDeque<Integer> depths = new ArrayDeque<>();
        HashSet<String> visited = new HashSet<>();
        queue.addLast(currentNodeKey);
        depths.addLast(0);
        visited.add(currentNodeKey);

        while (!queue.isEmpty()) {
            String current = queue.pollFirst();
            int depth = depths.pollFirst();
            if (depth >= maxDepth) {
                continue;
            }
            for (Edge edge : RouteTableReader.outgoing(current, definition.routeTable())) {
                String next = edge.targetNodeKey();
                if (next == null || next.isBlank() || !visited.add(next)) {
                    continue;
                }
                long nodeId = nodeIdFor(tokenId, next);
                ensureInitialized(instanceId, nodeId, next);
                queue.addLast(next);
                depths.addLast(depth + 1);
            }
        }
    }

    /**
     * 方法说明：确保节点在 Holder 中存在初始占位状态。
     * <p>
     * 已存在状态时不重复发布；不存在时创建占位状态。
     */
    private void ensureInitialized(long instanceId, long nodeId, String nodeKey) {
        if (get(instanceId, nodeId).isPresent()) {
            return;
        }
        publish(NodeState.freshInit(instanceId, nodeId, nodeKey, 1));
    }

    /**
     * 方法说明：与 DefaultWorkflowKernel.nodeIdFor 保持一致的节点聚合 ID 推导。
     */
    private long nodeIdFor(long tokenId, String nodeKey) {
        return NodeIdCodec.nodeIdFor(tokenId, nodeKey);
    }

    /**
     * 方法说明：返回当前缓存实例数，供运行时指标和压测观测。
     */
    public int size() {
        holders.cleanUp();
        return (int) holders.estimatedSize();
    }
}
