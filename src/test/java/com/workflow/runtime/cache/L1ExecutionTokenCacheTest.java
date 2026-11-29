/** 模块说明：验证 Worker Heap L1 Token 缓存。 */
package com.workflow.runtime.cache;

import com.workflow.runtime.model.ExecutionToken;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class L1ExecutionTokenCacheTest {

    @Test
    /** 方法说明：验证 L1 缓存在容量超限时淘汰条目：容量有界、新条目保留、访问过的热点条目优先保留。 */
    void evictsLeastRecentlyUsedTokenWhenCapacityExceeded() {
        ExecutionTokenCache cache = new L1ExecutionTokenCache(2);
        cache.put(ExecutionToken.root(1L, "a"));
        cache.put(ExecutionToken.root(2L, "b"));

        assertTrue(cache.get(1L).isPresent());
        cache.put(ExecutionToken.root(3L, "c"));

        assertTrue(cache.get(3L).isPresent());
        assertTrue(cache.get(1L).isPresent());
        assertEquals(2, cache.size());
    }

    @Test
    /** 方法说明：验证缓存容量必须为正数，避免运行期配置无效缓存。 */
    void rejectsNonPositiveCapacity() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new L1ExecutionTokenCache(0));
    }

    @Test
    /** 方法说明：测量 Token L1 缓存连续写入热路径，容量维护仍由 size() 收敛。 */
    void measuresPutHotPathWithoutChangingCapacityContract() {
        int count = Integer.getInteger("workflow.cache.benchmark.count", 100_000);
        int capacity = count / 2;
        ExecutionTokenCache cache = new L1ExecutionTokenCache(capacity);
        for (int i = 0; i < 10_000; i++) {
            cache.put(ExecutionToken.root(1_000_000L + i, "warmup"));
        }

        long started = System.nanoTime();
        for (int i = 0; i < count; i++) {
            cache.put(ExecutionToken.root(i + 1L, "approve"));
        }
        long elapsedNanos = System.nanoTime() - started;
        int observedSize = cache.size();

        System.out.printf("token-cache-put count=%d capacity=%d elapsedMs=%.2f throughputPerSecond=%.2f size=%d%n",
                count, capacity, elapsedNanos / 1_000_000.0,
                count * 1_000_000_000.0 / elapsedNanos, observedSize);
        assertTrue(observedSize <= capacity);
        assertTrue(observedSize > 0);
    }
}
