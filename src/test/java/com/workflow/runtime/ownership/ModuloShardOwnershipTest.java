/** 模块说明：验证静态取模分片归属和节点配置边界。 */
package com.workflow.runtime.ownership;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ModuloShardOwnershipTest {

    @Test
    /** 方法说明：同一实例始终映射到稳定分片，并能正确判断本地归属与归属节点。 */
    void mapsSameInstanceToStableShardAndOwner() {
        ShardOwnership ownership = new ModuloShardOwnership(4096, 2, 4);

        assertEquals(com.workflow.common.ShardHash.shardOf(1001L, 4096), ownership.shardOf(1001L));
        assertEquals(ownership.shardOf(1001L) % 4 == 2, ownership.isLocalOwner(1001L));
        assertEquals(ownership.ownerNodeOf(1001L), ownership.ownerNodeOf(1001L));
    }

    @Test
    /** 方法说明：分片数非正、节点编号为负或节点数不满足要求时拒绝构造。 */
    void rejectsInvalidNodeConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new ModuloShardOwnership(0, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new ModuloShardOwnership(4, -1, 2));
        assertThrows(IllegalArgumentException.class, () -> new ModuloShardOwnership(4, 2, 2));
    }

    @Test
    /** 方法说明：每个分片都必须解析到配置范围内的唯一归属节点。 */
    void everyShardHasExactlyOneConfiguredOwner() {
        ShardOwnership ownership = new ModuloShardOwnership(16, 1, 3);

        for (int shard = 0; shard < 16; shard++) {
            assertTrue(ownership.ownerNodeOfShard(shard) >= 0);
            assertTrue(ownership.ownerNodeOfShard(shard) < 3);
        }
    }
}
