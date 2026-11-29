/** 模块说明：验证待落库运行时变更缓存的 LSN 顺序语义。 */
package com.workflow.runtime.cache;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.common.enums.TaskStatus;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;

class PendingChangeStoreTest {

    @Test
    /** 方法说明：旧批次刷盘完成时不能清理已经写入缓存的新批次。 */
    void evictOlderFlushDoesNotRemoveNewerPendingChange() {
        PendingChangeStore cache = new PendingChangeStore();
        ChangeSet oldChange = new ChangeSet();
        oldChange.setInstanceId(1001L);
        oldChange.setLsn(10L);
        ChangeSet newChange = new ChangeSet();
        newChange.setInstanceId(1001L);
        newChange.setLsn(11L);

        cache.update(1001L, oldChange);
        cache.update(1001L, newChange);
        cache.evict(1001L, 10L);

        assertTrue(cache.get(1001L).isPresent());
    }

    @Test
    /** 方法说明：连续多个未落库 ChangeSet 必须全部保留，避免查询遗漏早于最新批次的任务变更。 */
    void keepsAllPendingChangesUntilTheirOwnLsnIsFlushed() {
        PendingChangeStore cache = new PendingChangeStore();
        ChangeSet first = new ChangeSet();
        first.setInstanceId(2002L);
        first.setLsn(20L);
        first.getTaskChanges().add(new TaskStatusChange(1L, TaskStatus.PENDING.code, TaskStatus.APPROVED.code, 0L));
        ChangeSet second = new ChangeSet();
        second.setInstanceId(2002L);
        second.setLsn(21L);
        second.getTaskChanges().add(new TaskStatusChange(2L, TaskStatus.PENDING.code, TaskStatus.REJECTED.code, 0L));

        cache.update(2002L, first);
        cache.update(2002L, second);

        assertEquals(2, cache.getAll(2002L).size());
        cache.evict(2002L, 20L);
        assertEquals(1, cache.getAll(2002L).size());
        assertEquals(21L, cache.get(2002L).orElseThrow().getLsn());
    }

    @Test
    /** 方法说明：未刷盘期间可通过 businessKey 命中启动变更；仅当启动 LSN 真正落库 evict 后才清理索引。 */
    void indexesAndEvictsBusinessKeyByStartupLsn() {
        PendingChangeStore store = new PendingChangeStore();
        ChangeSet startChange = new ChangeSet();
        startChange.setInstanceId(3003L);
        startChange.setLsn(31L);
        startChange.setInstanceStartChange(new InstanceStartChange(
                3003L, 100L, 1, 88L, "RUNNING", Map.of("k", "v"),
                LocalDateTime.now(), 9001L, null, null, 0, "BIZ-PENDING-001"));

        store.update(3003L, startChange);

        assertTrue(store.findStartByBusinessKey("BIZ-PENDING-001").isPresent());
        assertEquals(3003L, store.findStartByBusinessKey("BIZ-PENDING-001").orElseThrow().instanceId());

        // 更小 LSN 的 evict 不得提前清除启动键
        store.evict(3003L, 30L);
        assertTrue(store.findStartByBusinessKey("BIZ-PENDING-001").isPresent());

        // 启动所在 LSN 落库 evict 后自动摘除索引
        store.evict(3003L, 31L);
        assertTrue(store.findStartByBusinessKey("BIZ-PENDING-001").isEmpty());
    }
}
