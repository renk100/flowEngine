/** 模块说明：实例级不可变运行快照，供查询线程无锁读取。 */
package com.workflow.runtime.cache;

import com.workflow.runtime.state.NodeStateSnapshot;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Holder 对外发布的 COW 读模型。快照只包含运行控制态，不替代 WAL 或 MySQL
 * 事实来源；实例被淘汰后仍可从持久化基线和 WAL 重新构建。
 */
public record InstanceStateSnapshot(Long instanceId, String status, long lastAppliedLsn,
                                    Map<Long, NodeStateSnapshot> nodes) {

    /** 方法说明：创建防御性副本，阻止发布后的节点集合被调用方修改。 */
    public InstanceStateSnapshot {
        Map<Long, NodeStateSnapshot> copy = new LinkedHashMap<>();
        if (nodes != null) {
            nodes.forEach((nodeId, node) -> copy.put(nodeId, copyNode(node)));
        }
        nodes = Map.copyOf(copy);
    }

    /** 方法说明：复制节点快照中的位图和任务索引，保证 COW 快照真正不可变。 */
    private static NodeStateSnapshot copyNode(NodeStateSnapshot node) {
        return new NodeStateSnapshot(node.nodeId(), node.instanceId(), node.nodeDefKey(),
                node.version(), node.lastAppliedLsn(),
                Arrays.copyOf(node.statusBitmap(), node.statusBitmap().length),
                Map.copyOf(node.ordinalToTaskId()), node.taskCount(), node.terminated());
    }
}
