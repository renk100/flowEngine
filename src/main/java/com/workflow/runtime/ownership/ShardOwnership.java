/** 模块说明：定义流程实例到静态分片和节点归属的计算边界。 */
package com.workflow.runtime.ownership;

/**
 * 根据流程实例 ID 确定分片和负责节点。
 *
 * 依赖说明：只依赖稳定的哈希和部署配置，不依赖外部协调组件。
 */
public interface ShardOwnership {

    /** 方法说明：计算流程实例所属分片。 */
    int shardOf(long instanceId);

    /** 方法说明：计算指定分片的节点归属。 */
    int ownerNodeOfShard(int shardKey);

    /** 方法说明：计算流程实例的节点归属。 */
    default int ownerNodeOf(long instanceId) {
        return ownerNodeOfShard(shardOf(instanceId));
    }

    /** 方法说明：判断当前节点是否负责指定流程实例。 */
    boolean isLocalOwner(long instanceId);

    /** 方法说明：返回分片总数。 */
    int shardCount();

    /** 方法说明：返回当前节点编号。 */
    int nodeId();

    /** 方法说明：返回静态节点总数。 */
    int nodeCount();
}
