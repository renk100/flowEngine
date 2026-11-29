/** 模块说明：保存单个节点的可变运行态，供同一分片 Worker 复用。 */
package com.workflow.runtime.cache;

import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.state.NodeStateSnapshot;


/**
 * 节点级 Holder。NodeState 只在所属分片 Worker 内被修改，缓存对外返回副本，
 * 避免 WAL 尚未确认时把失败命令提前写入长期状态。
 */
public final class NodeStateHolder {
    private final Long nodeId;
    private final String nodeDefKey;
    private NodeState state;

    /** 方法说明：创建节点 Holder，并复制初始状态。 */
    public NodeStateHolder(NodeState state) {
        if (state == null || state.getNodeId() == null) {
            throw new IllegalArgumentException("node state with nodeId is required");
        }
        this.nodeId = state.getNodeId();
        this.nodeDefKey = state.getNodeDefKey();
        this.state = state.copy();
    }

    /** 方法说明：返回节点标识。 */
    public Long nodeId() { return nodeId; }

    /** 方法说明：返回编译定义节点 key。 */
    public String nodeDefKey() { return nodeDefKey; }

    /** 方法说明：读取状态副本，防止调用方绕过 Holder 生命周期直接修改缓存。 */
    public synchronized NodeState copyState() { return state.copy(); }

    /** 方法说明：生成当前节点的不可变快照副本，供实例 COW 快照发布。 */
    public synchronized NodeStateSnapshot snapshot() {
        return state.snapshot();
    }

    /** 方法说明：在 WAL 确认后发布最新节点状态副本。 */
    public synchronized void publish(NodeState state) {
        if (state == null || !nodeId.equals(state.getNodeId())) {
            throw new IllegalArgumentException("node state does not match holder nodeId");
        }
        this.state = state.copy();
    }
}
