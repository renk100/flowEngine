/** 模块说明：验证性能归因指标能够区分 WAL、Worker、SQL、StorageSink 和路由副作用。 */
package com.workflow.runtime.metrics;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** EngineMetrics 的字段契约测试，防止后续优化只保留总耗时而丢失归因维度。 */
class EngineMetricsTest {
    @Test
    /** 方法说明：所有阶段计数和延迟窗口都必须进入同一个一致快照。 */
    void snapshotContainsAttributionCounters() {
        EngineMetrics metrics = new EngineMetrics();
        metrics.walQueueWait(1_000_000L);
        metrics.walBatchFormation(2_000_000L);
        metrics.walAppendLatency(3_000_000L);
        metrics.walFutureWait(4_000_000L);
        metrics.workerQueueWait(5_000_000L);
        metrics.requestPreWal(5_500_000L);
        metrics.requestDurableAck(5_600_000L);
        metrics.requestPostWal(5_700_000L);
        metrics.sqlExecuted("mapper.insert", false, 3, 6_000_000L);
        metrics.sqlExecuted("mapper.select", true, 1, 7_000_000L);
        metrics.storageTransactionFinished(true, 2, 8_000_000L);
        metrics.routeLocalHit();
        metrics.routeRemoteRead();
        metrics.routeAsyncEnqueued();
        metrics.routeSyncFallback();
        metrics.routeRetry();
        metrics.routeFailure();

        EngineMetrics.Snapshot snapshot = metrics.snapshot();
        assertEquals(2, snapshot.sqlCalls());
        assertEquals(1, snapshot.sqlQueries());
        assertEquals(1, snapshot.sqlUpdates());
        assertEquals(4, snapshot.sqlBatchRows());
        assertEquals(1, snapshot.storageTransactions());
        assertEquals(2, snapshot.storageChangeSets());
        assertEquals(1, snapshot.routeLocalHits());
        assertEquals(1, snapshot.routeRemoteReads());
        assertEquals(1, snapshot.routeAsyncEnqueued());
        assertEquals(1, snapshot.routeSyncFallbacks());
        assertEquals(1, snapshot.routeRetries());
        assertEquals(1, snapshot.routeFailures());
        assertEquals(1, snapshot.walQueueWait().count());
        assertEquals(1, snapshot.workerQueueWait().count());
        assertEquals(1, snapshot.requestPreWal().count());
        assertEquals(1, snapshot.requestDurableAck().count());
        assertEquals(1, snapshot.requestPostWal().count());
        assertEquals(0, snapshot.storageQueueWait().count());
        assertEquals(2, snapshot.sqlLatency().count());
        assertEquals(1, snapshot.sqlLatencyByStatement().get("mapper.insert").count());
    }
}
