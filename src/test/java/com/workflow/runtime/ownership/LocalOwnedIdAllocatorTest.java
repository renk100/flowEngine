/** 模块说明：验证归属亲和 ID 分配器——多节点下实例 ID 必须归属本节点。 */
package com.workflow.runtime.ownership;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalOwnedIdAllocatorTest {

    /** 归属桩：偶数 ID 归本节点（nodeId=0，nodeCount=2），奇数归另一节点。 */
    private static final ShardOwnership EVEN_LOCAL = new ShardOwnership() {
        /** 方法说明：计算实例所属分片键（分片归属测试桩）。 */
        @Override public int shardOf(long instanceId) { return (int) (instanceId % 4096); }
        /** 方法说明：计算分片所属节点编号（分片归属测试桩）。 */
        @Override public int ownerNodeOfShard(int shardKey) { return shardKey % 2; }
        /** 方法说明：判断实例是否归属本节点（分片归属测试桩）。 */
        @Override public boolean isLocalOwner(long instanceId) { return instanceId % 2 == 0; }
        /** 方法说明：返回分片总数（分片归属测试桩）。 */
        @Override public int shardCount() { return 4096; }
        /** 方法说明：返回本节点编号（分片归属测试桩）。 */
        @Override public int nodeId() { return 0; }
        /** 方法说明：返回节点总数（分片归属测试桩）。 */
        @Override public int nodeCount() { return 2; }
    };

    @Test
    /** 方法说明：单节点（nodeCount=1）直接透传，不引入采样开销。 */
    void passesThroughForSingleNode() {
        AtomicLong raw = new AtomicLong(1L);
        ShardOwnership single = new ShardOwnership() {
            /** 方法说明：计算实例所属分片键（分片归属测试桩）。 */
            @Override public int shardOf(long instanceId) { return 0; }
            /** 方法说明：计算分片所属节点编号（分片归属测试桩）。 */
            @Override public int ownerNodeOfShard(int shardKey) { return 0; }
            /** 方法说明：判断实例是否归属本节点（分片归属测试桩）。 */
            @Override public boolean isLocalOwner(long instanceId) { return true; }
            /** 方法说明：返回分片总数（分片归属测试桩）。 */
            @Override public int shardCount() { return 4096; }
            /** 方法说明：返回本节点编号（分片归属测试桩）。 */
            @Override public int nodeId() { return 0; }
            /** 方法说明：返回节点总数（分片归属测试桩）。 */
            @Override public int nodeCount() { return 1; }
        };
        LocalOwnedIdAllocator allocator = new LocalOwnedIdAllocator(raw::getAndIncrement, single);

        assertEquals(1L, allocator.getAsLong(), "单节点应原样返回序列值（含奇数）");
        assertEquals(2L, allocator.getAsLong());
    }

    @Test
    /** 方法说明：多节点下跳过非归属候选，只返回归属本节点的 ID（创建节点 = 归属节点）。 */
    void samplesUntilLocalOwnedId() {
        AtomicLong raw = new AtomicLong(1L);   // 序列 1,2,3,4...：奇数被跳过
        LocalOwnedIdAllocator allocator = new LocalOwnedIdAllocator(raw::getAndIncrement, EVEN_LOCAL);

        assertEquals(2L, allocator.getAsLong());
        assertEquals(4L, allocator.getAsLong());
        assertEquals(6L, allocator.getAsLong());
        assertEquals(7L, raw.get(), "应恰好消耗到 6（跳过 1/3/5）");
    }

    @Test
    /** 方法说明：归属配置异常（永远采不到本地 ID）时快速失败，而不是死循环。 */
    void failsFastWhenNoLocalCandidateExists() {
        ShardOwnership neverLocal = new ShardOwnership() {
            /** 方法说明：计算实例所属分片键（分片归属测试桩）。 */
            @Override public int shardOf(long instanceId) { return 0; }
            /** 方法说明：计算分片所属节点编号（分片归属测试桩）。 */
            @Override public int ownerNodeOfShard(int shardKey) { return 0; }
            /** 方法说明：判断实例是否归属本节点（分片归属测试桩）。 */
            @Override public boolean isLocalOwner(long instanceId) { return false; }
            /** 方法说明：返回分片总数（分片归属测试桩）。 */
            @Override public int shardCount() { return 4096; }
            /** 方法说明：返回本节点编号（分片归属测试桩）。 */
            @Override public int nodeId() { return 0; }
            /** 方法说明：返回节点总数（分片归属测试桩）。 */
            @Override public int nodeCount() { return 2; }
        };
        AtomicLong raw = new AtomicLong(1L);
        LocalOwnedIdAllocator allocator = new LocalOwnedIdAllocator(raw::getAndIncrement, neverLocal);

        IllegalStateException error = assertThrows(IllegalStateException.class, allocator::getAsLong);
        assertTrue(error.getMessage().contains("workflow.node-count"), "错误信息应提示归属配置检查");
    }
}
