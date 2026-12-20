/** 模块说明：验证节点心跳服务——同 nodeId 双实例检测与宕机接管。 */
package com.workflow.runtime.ownership;

import com.workflow.persistence.mapper.NodeHeartbeatMapper;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NodeHeartbeatServiceTest {

    @Test
    /** 方法说明：首次启动注册心跳并允许后续（同 nodeId 第二次启动被拒绝，防双实例）。 */
    void rejectsSecondInstanceWithSameNodeId() {
        InMemoryHeartbeatMapper mapper = new InMemoryHeartbeatMapper();
        NodeHeartbeatService first = new NodeHeartbeatService(mapper, 1, "host-a:100", 30L, 3600L);
        try {
            assertDoesNotThrow(first::start, "首次启动应注册成功");
            NodeHeartbeatService second = new NodeHeartbeatService(mapper, 1, "host-b:200", 30L, 3600L);
            IllegalStateException error = assertThrows(IllegalStateException.class, second::start);
            assertTrue(error.getMessage().contains("节点编号冲突"), "错误信息应指明 nodeId 冲突");
        } finally {
            first.close();
        }
    }

    @Test
    /** 方法说明：旧实例宕机（心跳过期）后新实例可接管——无需人工清理心跳行。 */
    void takesOverAfterLeaseExpiry() {
        InMemoryHeartbeatMapper mapper = new InMemoryHeartbeatMapper();
        // 模拟旧实例 1 小时前的心跳（已过期）
        mapper.tryInsert(2, "dead-host:1");
        mapper.rows.get(2).lastSeen = LocalDateTime.now().minusHours(1);

        NodeHeartbeatService replacement = new NodeHeartbeatService(mapper, 2, "new-host:2", 30L, 3600L);
        try {
            assertDoesNotThrow(replacement::start, "过期心跳应可被新实例接管");
            assertTrue(mapper.rows.get(2).nodeInfo.contains("new-host"), "接管后应更新节点信息");
        } finally {
            replacement.close();
        }
    }

    @Test
    /** 方法说明：优雅停机释放心跳后，同 nodeId 可立即重启（不必等待 30 秒租约过期）。 */
    void gracefulShutdownAllowsImmediateRestart() {
        InMemoryHeartbeatMapper mapper = new InMemoryHeartbeatMapper();
        NodeHeartbeatService first = new NodeHeartbeatService(mapper, 3, "host-a:1", 30L, 3600L);
        first.start();
        first.close();
        assertTrue(mapper.rows.isEmpty(), "优雅停机应删除心跳行");

        NodeHeartbeatService second = new NodeHeartbeatService(mapper, 3, "host-a:2", 30L, 3600L);
        try {
            assertDoesNotThrow(second::start, "释放心跳后应立即允许重启");
        } finally {
            second.close();
        }
    }

    @Test
    /** 方法说明：不同 nodeId 互不影响（多节点正常并存）。 */
    void differentNodeIdsCoexist() {
        InMemoryHeartbeatMapper mapper = new InMemoryHeartbeatMapper();
        NodeHeartbeatService node0 = new NodeHeartbeatService(mapper, 0, "host-a:1", 30L, 3600L);
        NodeHeartbeatService node1 = new NodeHeartbeatService(mapper, 1, "host-b:2", 30L, 3600L);
        try {
            assertDoesNotThrow(node0::start);
            assertDoesNotThrow(node1::start);
        } finally {
            node0.close();
            node1.close();
        }
    }

    /** 内存心跳表替身：模拟 CAS 抢占/插入/续约语义。 */
    private static final class InMemoryHeartbeatMapper implements NodeHeartbeatMapper {
        private final ConcurrentHashMap<Integer, Row> rows = new ConcurrentHashMap<>();

        private static final class Row {
            volatile LocalDateTime lastSeen;
            volatile String nodeInfo = "";
        }

        @Override
        /** 方法说明：CAS 抢占过期心跳行并更新节点信息（内存心跳表替身）。 */
        public int tryAcquire(int nodeId, String nodeInfo, LocalDateTime staleBefore) {
            Row row = rows.get(nodeId);
            if (row == null || !row.lastSeen.isBefore(staleBefore)) {
                return 0;
            }
            row.lastSeen = LocalDateTime.now();
            row.nodeInfo = nodeInfo;
            return 1;
        }

        @Override
        /** 方法说明：插入新心跳行，已存在时返回 0（内存心跳表替身）。 */
        public int tryInsert(int nodeId, String nodeInfo) {
            Row created = new Row();
            created.lastSeen = LocalDateTime.now();
            created.nodeInfo = nodeInfo;
            return rows.putIfAbsent(nodeId, created) == null ? 1 : 0;
        }

        @Override
        /** 方法说明：查询节点最后心跳时间（内存心跳表替身）。 */
        public LocalDateTime lastSeen(int nodeId) {
            Row row = rows.get(nodeId);
            return row == null ? null : row.lastSeen;
        }

        @Override
        /** 方法说明：更新节点最后心跳时间（内存心跳表替身）。 */
        public int renew(int nodeId) {
            Row row = rows.get(nodeId);
            if (row == null) {
                return 0;
            }
            row.lastSeen = LocalDateTime.now();
            return 1;
        }

        @Override
        /** 方法说明：删除节点心跳行并返回是否释放成功（内存心跳表替身）。 */
        public int release(int nodeId) {
            return rows.remove(nodeId) == null ? 0 : 1;
        }
    }
}
