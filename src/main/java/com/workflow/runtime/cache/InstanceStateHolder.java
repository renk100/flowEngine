/** 模块说明：保存一个流程实例的节点运行态集合。 */
package com.workflow.runtime.cache;

import com.workflow.runtime.state.NodeState;

import java.util.Map;
import java.util.LinkedHashMap;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import com.workflow.runtime.state.NodeStateSnapshot;


/** 实例级状态容器，命令路径命中后不再重复从 task_instance 重建 NodeState。 */
public final class InstanceStateHolder {
    private final Long instanceId;
    private final Map<Long, NodeStateHolder> nodes = new ConcurrentHashMap<>();
    private volatile String instanceStatus;
    private volatile InstanceStateSnapshot snapshot;

    /** 方法说明：创建指定实例的状态容器。 */
    public InstanceStateHolder(Long instanceId) {
        if (instanceId == null) {
            throw new IllegalArgumentException("instanceId is required");
        }
        this.instanceId = instanceId;
        this.snapshot = new InstanceStateSnapshot(instanceId, null, 0L, Map.of());
    }

    /** 方法说明：返回实例 ID。 */
    public Long instanceId() { return instanceId; }

    /** 方法说明：读取指定节点 Holder，不命中时返回空。 */
    public Optional<NodeStateHolder> get(Long nodeId) {
        return Optional.ofNullable(nodes.get(nodeId));
    }

    /** 方法说明：发布 WAL 已确认的节点状态。 */
    public synchronized NodeStateHolder publish(NodeState state) {
        NodeStateHolder holder = nodes.computeIfAbsent(state.getNodeId(), ignored -> new NodeStateHolder(state));
        holder.publish(state);
        publishSnapshot();
        return holder;
    }

    /** 方法说明：发布与节点状态同一 WAL 中确认的实例状态。 */
    public synchronized void publishStatus(String status) {
        if (status != null) {
            this.instanceStatus = status;
            publishSnapshot();
        }
    }

    /** 方法说明：读取最近一次 WAL 确认的实例状态。 */
    public Optional<String> status() {
        return Optional.ofNullable(instanceStatus);
    }

    /** 方法说明：无锁读取当前实例快照，查询线程不会遍历可变 Holder。 */
    public InstanceStateSnapshot snapshot() {
        return snapshot;
    }

    /** 方法说明：按当前节点 Holder 集合构造并原子替换 COW 快照指针。 */
    private void publishSnapshot() {
        Map<Long, NodeStateSnapshot> nodeSnapshots = new LinkedHashMap<>();
        long lastAppliedLsn = 0L;
        nodes.forEach((nodeId, holder) -> {
            nodeSnapshots.put(nodeId, holder.snapshot());
        });
        for (var node : nodeSnapshots.values()) {
            lastAppliedLsn = Math.max(lastAppliedLsn, node.lastAppliedLsn());
        }
        snapshot = new InstanceStateSnapshot(instanceId, instanceStatus, lastAppliedLsn, nodeSnapshots);
    }
}
