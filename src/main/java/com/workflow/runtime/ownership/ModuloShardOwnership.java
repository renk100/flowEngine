/** 模块说明：使用稳定取模规则实现无外部协调组件的分片归属。 */
package com.workflow.runtime.ownership;

import com.workflow.common.ShardHash;

/**
 * 静态取模分片归属实现。
 * <p>
 * 规则：shard = floorMod(hash(instanceId), shardCount)，owner = shard % nodeCount。
 * 节点扩缩容需要通过部署配置变更完成，不能在运行中动态修改 nodeCount。
 */
public record ModuloShardOwnership(int shardCount, int nodeId, int nodeCount) implements ShardOwnership {
    /**
     * 方法说明：校验静态分片和节点配置。
     */
    public ModuloShardOwnership {
        if (shardCount <= 0) {
            throw new IllegalArgumentException("shardCount must be positive");
        }
        if (nodeCount <= 0) {
            throw new IllegalArgumentException("nodeCount must be positive");
        }
        if (nodeId < 0 || nodeId >= nodeCount) {
            throw new IllegalArgumentException("nodeId must be in [0, nodeCount)");
        }
    }

    @Override
    /** 方法说明：通过 MurmurHash3 fmix64 强混洗计算稳定分片。
     * Long.hashCode（高32^低32）对雪花 ID（timestamp<<22|seq 的结构化连续值）聚集严重：
     * 实测 4 万实例只落 72 个分片（4096 个中），热点分片串行排队拖垮吞吐。 */
    public int shardOf(long instanceId) {
        return ShardHash.shardOf(instanceId, shardCount);
    }

    @Override
    /** 方法说明：通过分片编号轮询分配静态节点归属。 */
    public int ownerNodeOfShard(int shardKey) {
        if (shardKey < 0 || shardKey >= shardCount) {
            throw new IllegalArgumentException("shardKey is outside configured range: " + shardKey);
        }
        return shardKey % nodeCount;
    }

    @Override
    /** 方法说明：判断当前节点是否负责指定实例。 */
    public boolean isLocalOwner(long instanceId) {
        return ownerNodeOf(instanceId) == nodeId;
    }
}
