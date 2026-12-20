/** 模块说明：验证事件 Outbox 批量领取、批量回调与失败标记语义。 */
package com.workflow.event;

import com.workflow.persistence.entity.EventOutboxEntity;
import com.workflow.persistence.mapper.EventOutboxMapper;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventDispatcherTest {

    @Test
    /** 方法说明：验证一次领取整批事件并整批回调监听器，且批内事件完整无缺。 */
    void dispatchesWholeBatchToListener() throws Exception {
        InMemoryEventOutbox outbox = new InMemoryEventOutbox();
        outbox.add(entity(1L, 100L, "TASKS_CREATED"));
        outbox.add(entity(2L, 100L, "NODE_LEFT"));
        outbox.add(entity(3L, 101L, "NODE_COMPLETED"));
        EventDispatcher dispatcher = new EventDispatcher(outbox, null, null, 10, 60_000, 1);
        List<DispatchedEvent> received = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        dispatcher.addListener(events -> {
            received.addAll(events);
            done.countDown();
        });

        dispatcher.pollOnce();
        assertTrue(done.await(2, TimeUnit.SECONDS), "异步派发应在超时前完成");
        // 标记 SENT 在回调之后执行，等待异步标记完成再断言（避免时序竞态）
        await(() -> outbox.sent.size() == 3, 2, TimeUnit.SECONDS);

        assertEquals(3, received.size());
        assertEquals(3, outbox.sent.size());
        assertTrue(outbox.sent.containsAll(List.of(1L, 2L, 3L)));
        assertEquals("TASKS_CREATED", received.get(0).eventType());
        assertEquals(List.of(7L, 8L), received.get(0).subjectIds());
        assertEquals(Map.of("nodeDefKey", "approve"), received.get(0).payload());
        assertEquals(100L, received.get(0).instanceId());
        dispatcher.close();
    }

    @Test
    /** 方法说明：验证监听器抛异常时整批标记 FAILED，且后续批次不受影响。 */
    void marksFailedBatchWhenListenerThrows() throws Exception {
        InMemoryEventOutbox outbox = new InMemoryEventOutbox();
        outbox.add(entity(1L, 100L, "TASKS_CREATED"));
        outbox.add(entity(2L, 100L, "NODE_LEFT"));
        EventDispatcher dispatcher = new EventDispatcher(outbox, null, null, 10, 60_000, 1);
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(1);
        dispatcher.addListener(events -> {
            calls.incrementAndGet();
            done.countDown();
            throw new IllegalStateException("downstream unavailable");
        });

        dispatcher.pollOnce();
        assertTrue(done.await(2, TimeUnit.SECONDS), "异步派发应在超时前完成");
        await(() -> outbox.failed.size() == 2, 2, TimeUnit.SECONDS);

        assertEquals(1, calls.get());
        assertEquals(0, outbox.sent.size(), "失败批不得标记 SENT");
        assertEquals(2, outbox.failed.size());
        assertTrue(outbox.failed.containsAll(List.of(1L, 2L)));
        dispatcher.close();
    }

    @Test
    /** 方法说明：领取后崩溃的残留（PROCESSING 超租约）必须被回收并重新投递——
     * 修复"事件永久卡在领取状态"的缺陷（多节点/崩溃恢复维度）。 */
    void reclaimsStaleClaimAndRedelivers() throws Exception {
        InMemoryEventOutbox outbox = new InMemoryEventOutbox();
        outbox.add(entity(1L, 100L, "TASKS_CREATED"));
        // 模拟节点 A 领取后崩溃：事件停在 PROCESSING，claimed_at 已是 1 小时前
        outbox.markStaleClaim(1L);
        // 租约 1 秒，确保超时残留可被回收
        EventDispatcher dispatcher = new EventDispatcher(outbox, null, null, 10, 60_000, 1, 1L);
        List<DispatchedEvent> received = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        dispatcher.addListener(events -> {
            received.addAll(events);
            done.countDown();
        });

        dispatcher.pollOnce();
        assertTrue(done.await(2, TimeUnit.SECONDS), "超时残留应被回收并重新投递");

        assertEquals(1, received.size(), "崩溃残留事件必须重新送达监听器");
        assertEquals(1L, received.getFirst().id());
        // 标记 SENT 在回调之后异步执行，等待完成再断言
        await(() -> outbox.sent.size() == 1, 2, TimeUnit.SECONDS);
        assertEquals(1, outbox.sent.size());
        dispatcher.close();
    }

    @Test
    /** 方法说明：验证无待派发事件时领取为空且不回调监听器。 */
    void pollsNothingWhenOutboxEmpty() {
        InMemoryEventOutbox outbox = new InMemoryEventOutbox();
        EventDispatcher dispatcher = new EventDispatcher(outbox, null, null, 10, 60_000, 1);
        AtomicInteger calls = new AtomicInteger();
        dispatcher.addListener(events -> calls.incrementAndGet());

        dispatcher.pollOnce();

        assertEquals(0, calls.get());
        assertTrue(outbox.sent.isEmpty());
        dispatcher.close();
    }

    @Test
    /** 方法说明：多节点部署下只领取本节点归属实例的事件——非归属事件保持 PENDING，
     * 由 owner 节点领取（否则恢复命令会被 WF-3102 拒绝且事件被误标 SENT，恢复永久丢失）。 */
    void skipsEventsOwnedByOtherNodes() throws Exception {
        var ownership = new com.workflow.runtime.ownership.ModuloShardOwnership(4096, 1, 2);
        long local = 1L;
        while (!ownership.isLocalOwner(local)) local++;
        long foreign = 1L;
        while (ownership.isLocalOwner(foreign)) foreign++;
        InMemoryEventOutbox outbox = new InMemoryEventOutbox();
        outbox.add(entity(1L, local, "TASKS_CREATED"));
        outbox.add(entity(2L, foreign, "TASKS_CREATED"));
        EventDispatcher dispatcher = new EventDispatcher(outbox, null, null, 10, 60_000, 1);
        dispatcher.setShardOwnership(ownership);
        List<DispatchedEvent> received = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        dispatcher.addListener(events -> {
            received.addAll(events);
            done.countDown();
        });

        dispatcher.pollOnce();
        assertTrue(done.await(2, TimeUnit.SECONDS), "本节点归属事件应被派发");
        await(() -> outbox.sent.size() == 1, 2, TimeUnit.SECONDS);

        assertEquals(1, received.size(), "非归属实例的事件不得被本节点领取");
        assertEquals(1L, received.getFirst().id());
        assertTrue(!outbox.sent.contains(2L), "非归属事件必须留给 owner 节点领取");
        dispatcher.close();
    }

    /** 方法说明：轮询等待条件成立，避免异步工作线程时序竞态。 */
    private static void await(Assertion condition, long timeout, TimeUnit unit) throws Exception {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (System.nanoTime() < deadline) {
            if (condition.evaluate()) {
                return;
            }
            Thread.sleep(5);
        }
        throw new AssertionError("条件未在超时内成立");
    }

    @FunctionalInterface
    private interface Assertion {
        boolean evaluate();
    }

    /** 方法说明：构造事件 Outbox 测试实体（指定主键、实例与事件类型）。 */
    private static EventOutboxEntity entity(Long id, Long instanceId, String eventType) {
        EventOutboxEntity entity = new EventOutboxEntity();
        entity.setId(id);
        entity.setInstanceId(instanceId);
        entity.setNodeId(200L);
        entity.setEventType(eventType);
        entity.setSubjectIdsJson("[7,8]");
        entity.setPayloadJson("{\"nodeDefKey\":\"approve\"}");
        entity.setTriggerLsn(42L);
        entity.setStatus(0);
        entity.setCreatedAt(LocalDateTime.now());
        return entity;
    }

    /** 内存 Outbox 替身：记录领取/发送/失败标记，模拟 PROCESSING(3) 状态机与租约回收。 */
    private static final class InMemoryEventOutbox implements EventOutboxMapper {
        private final List<EventOutboxEntity> pending = new ArrayList<>();
        private final List<Long> sent = new ArrayList<>();
        private final List<Long> failed = new ArrayList<>();

        /** 方法说明：把失败事件加入待重试集合。 */
        private void add(EventOutboxEntity entity) {
            pending.add(entity);
        }

        @Override public int batchInsertIgnore(List<EventOutboxEntity> entities) { return entities.size(); }
        @Override public List<EventOutboxEntity> selectPending(int limit, LocalDateTime now) {
            List<EventOutboxEntity> batch = new ArrayList<>();
            for (EventOutboxEntity entity : pending) {
                if (entity.getStatus() == 0 && batch.size() < limit) {
                    batch.add(entity);
                }
            }
            return batch;
        }
        @Override public int claimBatch(List<Long> ids) {
            int claimed = 0;
            for (EventOutboxEntity entity : pending) {
                if (ids.contains(entity.getId()) && entity.getStatus() == 0) {
                    entity.setStatus(3);
                    entity.setClaimedAt(LocalDateTime.now());
                    claimed++;
                }
            }
            return claimed;
        }
        @Override public List<EventOutboxEntity> selectClaimedByIds(List<Long> ids) {
            return pending.stream().filter(e -> ids.contains(e.getId()) && e.getStatus() == 3).toList();
        }
        @Override public int markSentBatch(List<Long> ids) {
            int updated = 0;
            for (EventOutboxEntity entity : pending) {
                if (ids.contains(entity.getId()) && entity.getStatus() == 3) {
                    entity.setStatus(1);
                    sent.add(entity.getId());
                    updated++;
                }
            }
            return updated;
        }
        @Override public int markFailedBatch(List<Long> ids) {
            int updated = 0;
            for (EventOutboxEntity entity : pending) {
                if (ids.contains(entity.getId()) && entity.getStatus() == 3) {
                    entity.setStatus(2);
                    failed.add(entity.getId());
                    updated++;
                }
            }
            return updated;
        }
        @Override public int reclaimStaleClaims(LocalDateTime staleBefore, int limit) {
            int reclaimed = 0;
            for (EventOutboxEntity entity : pending) {
                if (entity.getStatus() == 3
                        && (entity.getClaimedAt() == null || entity.getClaimedAt().isBefore(staleBefore))) {
                    entity.setStatus(0);
                    entity.setClaimedAt(null);
                    reclaimed++;
                    if (reclaimed >= limit) break;
                }
            }
            return reclaimed;
        }

        /** 方法说明：把指定事件伪造成"节点领取后崩溃"的租约超时残留（供回收测试）。 */
        void markStaleClaim(Long id) {
            pending.stream().filter(e -> e.getId().equals(id)).forEach(e -> {
                e.setStatus(3);
                e.setClaimedAt(LocalDateTime.now().minusHours(1));
            });
        }
    }
}