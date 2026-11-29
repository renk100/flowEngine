/** 模块说明：流程引擎源码文件 NodeStatusChange.java。 */
package com.workflow.changeset;

import com.workflow.common.enums.NodeStatus;

/**
 * Node aggregate terminal status mutation.
 *
 * 依赖说明：
 * - newStatus 为节点进入的终态。
 * - expectedVersion 为乐观锁校验版本。
 * - nodeDefKey 标识聚合所属节点定义 key，供 node_aggregate 首次插入使用。
 */
public record NodeStatusChange(NodeStatus oldStatus, NodeStatus newStatus, Long expectedVersion,
                               String nodeDefKey, Long nodeId) {

    /** 兼容旧构造函数（无节点定义 key）。 */
    public NodeStatusChange(NodeStatus oldStatus, NodeStatus newStatus, Long expectedVersion) {
        this(oldStatus, newStatus, expectedVersion, null, null);
    }

    /** 兼容已有调用方，仅补充节点定义 key。 */
    public NodeStatusChange(NodeStatus oldStatus, NodeStatus newStatus, Long expectedVersion, String nodeDefKey) {
        this(oldStatus, newStatus, expectedVersion, nodeDefKey, null);
    }
}
