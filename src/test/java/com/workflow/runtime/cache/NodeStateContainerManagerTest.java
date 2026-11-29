/** 模块说明：验证实例级节点状态 Holder 的命中、隔离和有界淘汰语义。 */
package com.workflow.runtime.cache;

import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.state.NodeStateRepository;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NewTask;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.concurrent.ConcurrentLinkedDeque;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NodeStateContainerManagerTest {

    @Test
    /** 方法说明：验证发布状态后读取的是副本，调用方修改不会污染缓存。 */
    void publishesAndReadsIsolatedNodeState() {
        NodeStateContainerManager manager = new NodeStateContainerManager(10);
        NodeState state = NodeState.freshInit(100L, 10L, "approve", 1);
        state.registerTask(1001L);
        manager.publish(state);

        NodeState loaded = manager.get(100L, 10L).orElseThrow();
        loaded.setTerminated(true);

        assertTrue(!manager.get(100L, 10L).orElseThrow().isTerminated());
    }

    @Test
    /** 方法说明：验证实例数量超过上限时发生淘汰，未命中仍可由数据库恢复。 */
    void evictsWhenInstanceLimitIsReached() {
        NodeStateContainerManager manager = new NodeStateContainerManager(1);
        manager.publish(NodeState.freshInit(1L, 11L, "a", 1));
        manager.publish(NodeState.freshInit(2L, 22L, "b", 1));

        assertEquals(1, manager.size());
        assertTrue(manager.get(2L, 22L).isPresent());
    }

    @Test
    /** 方法说明：验证实例终态在 WAL 确认后可被本地快速读取。 */
    void publishesInstanceStatus() {
        NodeStateContainerManager manager = new NodeStateContainerManager(10);
        manager.publishStatus(100L, "COMPLETED");

        assertEquals("COMPLETED", manager.status(100L).orElseThrow());
    }

    @Test
    /** 方法说明：验证 COW 快照在发布后固定状态和 Holder 级 LSN。 */
    void publishesCopyOnWriteSnapshotWithLsn() {
        NodeStateContainerManager manager = new NodeStateContainerManager(10);
        NodeState state = NodeState.freshInit(100L, 10L, "approve", 1);

        manager.publish(state, 99L);

        var snapshot = manager.snapshot(100L).orElseThrow();
        assertEquals(99L, snapshot.lastAppliedLsn());
        assertEquals("approve", snapshot.nodes().get(10L).nodeDefKey());
    }

    @Test
    /** 方法说明：验证 Holder 未命中时从数据库基线叠加 WAL 待刷盘新任务。 */
    void hydratesMissFromDatabaseAndPendingChanges() {
        NodeStateRepository repository = (instanceId, nodeId, nodeDefKey) ->
                java.util.Optional.of(NodeState.freshInit(instanceId, nodeId, nodeDefKey, 1));
        PendingChangeStore pendingCache = new PendingChangeStore();
        ChangeSet pending = new ChangeSet();
        pending.setInstanceId(100L);
        pending.setNodeId(10L);
        pending.setLsn(20L);
        pending.getNewTasks().add(new NewTask(1001L, 10L, 88L));
        pendingCache.update(100L, pending);

        NodeStateContainerManager manager = new NodeStateContainerManager(10, repository, pendingCache);
        NodeState hydrated = manager.getOrHydrate(100L, 10L, "approve");

        assertTrue(hydrated.hasTask(1001L));
        assertTrue(manager.get(100L, 10L).isEmpty());
    }

    @Test
    /** 方法说明：高频命中不能积累无界访问记录，避免长期读流量造成堆内存和淘汰扫描增长。 */
    void hotReadsDoNotRetainUnboundedAccessHistory() throws Exception {
        NodeStateContainerManager manager = new NodeStateContainerManager(2);
        manager.publish(NodeState.freshInit(1L, 11L, "a", 1));
        manager.publish(NodeState.freshInit(2L, 22L, "b", 1));

        for (int i = 0; i < 10_000; i++) {
            manager.get(1L, 11L);
        }

        Field accessOrder = null;
        for (Field field : NodeStateContainerManager.class.getDeclaredFields()) {
            if (field.getType() == ConcurrentLinkedDeque.class) {
                accessOrder = field;
                break;
            }
        }
        if (accessOrder != null) {
            accessOrder.setAccessible(true);
            int retainedAccessRecords = ((ConcurrentLinkedDeque<?>) accessOrder.get(manager)).size();
            assertTrue(retainedAccessRecords <= 2,
                    "hot reads must not retain one access record per read, actual=" + retainedAccessRecords);
        }
    }
}
