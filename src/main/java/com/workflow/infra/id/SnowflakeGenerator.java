/** 模块说明：实现 Snowflake 风格的全局唯一 ID 生成器。 */
package com.workflow.infra.id;

import com.workflow.common.Constants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Java 21 Snowflake-style ID 生成器。
 *
 * 依赖说明：
 * - 使用 AtomicLong 替代 synchronized，避免多线程串行化。
 * - 分片信息编码进 ID 低位，支持路由回退。
 * - 时钟回拨时复用 lastTimestamp 燃烧序列号，而非直接抛异常。
 */
public class SnowflakeGenerator {
    private static final Logger log = LoggerFactory.getLogger(SnowflakeGenerator.class);
    private static final long EPOCH = 1_7000_0000_0000L;
    private static final long MAX_SEQUENCE = ~(-1L << Constants.SEQUENCE_BITS);
    private static final int MAX_SHARD = (1 << Constants.WORKER_ID_BITS) - 1;

    /** CAS 状态：[timestamp, sequence]；用不可变数组 + AtomicReference 实现无锁推进。 */
    private final AtomicReference<long[]> state = new AtomicReference<>(new long[]{-1L, 0L});

    /** 方法说明：生成下一个全局唯一 ID，并将分片信息编码进 ID。 */
    public long next(int shardId) {
        if (shardId < 0 || shardId > MAX_SHARD) {
            throw new IllegalArgumentException("shardId must be between 0 and " + MAX_SHARD);
        }
        // CAS 无锁推进 [timestamp, sequence] 状态，冲突时重试
        while (true) {
            long[] current = state.get();
            long prevTimestamp = current[0];
            long prevSequence = current[1];

            long timestamp = System.currentTimeMillis();
            long newSequence;

            // 时钟回拨时复用上次时间戳并燃烧序列号，保证 ID 单调递增
            if (timestamp < prevTimestamp) {
                log.warn("时钟回拨 detected={} last={}，复用 lastTimestamp 燃烧序列号", timestamp, prevTimestamp);
                timestamp = prevTimestamp;
            }

            // 同毫秒序列号递增，溢出时等待下一毫秒
            if (timestamp == prevTimestamp) {
                newSequence = (prevSequence + 1) & MAX_SEQUENCE;
                if (newSequence == 0) {
                    timestamp = waitNextMillis(prevTimestamp);
                    newSequence = 0L;
                }
            } else {
                newSequence = 0L;
            }

            long[] newState = new long[]{timestamp, newSequence};
            if (state.compareAndSet(current, newState)) {
                // 按 [时间戳][分片][序列号] 拼装 64 位 ID
                return ((timestamp - EPOCH) << (Constants.WORKER_ID_BITS + Constants.SEQUENCE_BITS))
                        | ((long) shardId << Constants.SEQUENCE_BITS)
                        | newSequence;
            }
        }
    }

    /** 方法说明：从全局 ID 中解析生成该 ID 时使用的分片编号。 */
    public static int extractShard(long id) {
        return (int) ((id >> Constants.SEQUENCE_BITS) & MAX_SHARD);
    }

    /** 方法说明：等待时钟进入下一个毫秒，避免同毫秒序列号溢出。 */
    private long waitNextMillis(long fromTimestamp) {
        long next = System.currentTimeMillis();
        while (next <= fromTimestamp) {
            next = System.currentTimeMillis();
        }
        return next;
    }
}
