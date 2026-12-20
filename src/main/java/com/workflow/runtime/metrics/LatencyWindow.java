/** 模块说明：提供无锁、有界的延迟采样窗口，用于计算运行时 P50/P95/P99。 */
package com.workflow.runtime.metrics;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;

/** 生产路径只做一次数组写入，排序只发生在读取指标快照时。 */
final class LatencyWindow {
    private final AtomicLongArray values;
    private final AtomicInteger cursor = new AtomicInteger();
    private final AtomicInteger size = new AtomicInteger();

    /** 方法说明：创建指定容量的环形延迟采样窗口。 */
    LatencyWindow(int capacity) {
        values = new AtomicLongArray(capacity);
    }

    /** 方法说明：记录一次非负延迟样本，覆盖环形窗口中最旧的数据。 */
    void record(long nanos) {
        int index = Math.floorMod(cursor.getAndIncrement(), values.length());
        values.set(index, Math.max(0L, nanos));
        size.accumulateAndGet(Math.min(values.length(), cursor.get()), Math::max);
    }

    /** 方法说明：复制并排序当前样本，计算 P50/P95/P99 延迟分位数。 */
    EngineMetrics.Percentiles percentiles() {
        int count = Math.min(values.length(), size.get());
        if (count == 0) return EngineMetrics.Percentiles.empty();
        long[] snapshot = new long[count];
        for (int i = 0; i < count; i++) snapshot[i] = values.get(i);
        Arrays.sort(snapshot);
        return new EngineMetrics.Percentiles(
                percentile(snapshot, 0.50), percentile(snapshot, 0.95), percentile(snapshot, 0.99), count);
    }

    /** 方法说明：按最近秩法从已排序样本中取指定比例的分位值。 */
    private long percentile(long[] sorted, double ratio) {
        int index = Math.min(sorted.length - 1, (int) Math.ceil(sorted.length * ratio) - 1);
        return sorted[Math.max(0, index)];
    }
}
