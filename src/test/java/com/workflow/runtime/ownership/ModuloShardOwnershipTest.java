/** 模块说明：验证静态取模分片归属和节点配置边界。 */
package com.workflow.runtime.ownership;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ModuloShardOwnershipTest {

    @Test
    void mapsSameInstanceToStableShardAndOwner() {
        ShardOwnership ownership = new ModuloShardOwnership(4096, 2, 4);

        assertEquals(com.workflow.common.ShardHash.shardOf(1001L, 4096), ownership.shardOf(1001L));
        assertEquals(ownership.shardOf(1001L) % 4 == 2, ownership.isLocalOwner(1001L));
        assertEquals(ownership.ownerNodeOf(1001L), ownership.ownerNodeOf(1001L));
    }

    @Test
    void rejectsInvalidNodeConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new ModuloShardOwnership(0, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new ModuloShardOwnership(4, -1, 2));
        assertThrows(IllegalArgumentException.class, () -> new ModuloShardOwnership(4, 2, 2));
    }

    @Test
    void everyShardHasExactlyOneConfiguredOwner() {
        ShardOwnership ownership = new ModuloShardOwnership(16, 1, 3);

        for (int shard = 0; shard < 16; shard++) {
            assertTrue(ownership.ownerNodeOfShard(shard) >= 0);
            assertTrue(ownership.ownerNodeOfShard(shard) < 3);
        }
    }
}
