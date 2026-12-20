/** 模块说明：基于 Caffeine 内存缓存的短窗口请求防抖实现（支持注入时钟便于精确单测）。 */
package com.workflow.infra.idempotent;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * 单机有界内存请求指纹防抖存储，同时作为 Redis 不可用时的本地降级兜底。
 */
public class InMemoryRequestDeduplicationStore implements RequestDeduplicationStore {
    /** 节点内唯一盐值前缀 + 单调序号，保证跨实例共享 Redis 时无 UUID 计算开销也全局不撞令牌。 */
    private static final String JVM_SALT = Long.toHexString(ThreadLocalRandom.current().nextLong()) + ":";

    private final Cache<String, Entry> cache;
    private final LongSupplier nanoClock;
    private final AtomicLong tokenSequence = new AtomicLong();

    /** 方法说明：请求防抖内存条目：过期纳秒时间与持有者令牌。 */
    private record Entry(long expireNanos, String token) {}

    /** 方法说明：使用默认系统纳秒时钟创建内存请求防抖存储。 */
    public InMemoryRequestDeduplicationStore(int maxEntries, Duration maxTtl) {
        this(maxEntries, maxTtl, System::nanoTime);
    }

    /** 方法说明：支持注入时钟创建内存请求防抖存储，便于单元测试确定性推进时间窗口。 */
    public InMemoryRequestDeduplicationStore(int maxEntries, Duration maxTtl, LongSupplier nanoClock) {
        if (nanoClock == null) {
            throw new IllegalArgumentException("nanoClock is required");
        }
        Duration effectiveTtl = (maxTtl == null || maxTtl.isZero() || maxTtl.isNegative())
                ? Duration.ofSeconds(10) : maxTtl;
        this.cache = Caffeine.newBuilder()
                .maximumSize(Math.max(1, maxEntries))
                .expireAfterWrite(effectiveTtl)
                .build();
        this.nanoClock = nanoClock;
    }

    @Override
    /** 方法说明：原子校验当前指纹是否在防重窗口内；过期或首次进入则刷新截止时间并放行。 */
    public boolean tryAcquire(String fingerprint, Duration window) {
        return tryAcquireToken(fingerprint, window) != null;
    }

    @Override
    /** 方法说明：原子抢占防重窗口并返回本次占用的唯一持锁令牌，供异常释放阶段执行 Compare-And-Delete。 */
    public String tryAcquireToken(String fingerprint, Duration window) {
        if (fingerprint == null || fingerprint.isBlank()
                || window == null || window.isZero() || window.isNegative()) {
            return "bypass";
        }
        long nowNanos = nanoClock.getAsLong();
        long windowNanos = window.toNanos();
        String newToken = JVM_SALT + Long.toHexString(tokenSequence.incrementAndGet());
        AtomicReference<String> acquiredToken = new AtomicReference<>(null);
        cache.asMap().compute(fingerprint, (ignored, existing) -> {
            if (existing != null && nowNanos < existing.expireNanos()) {
                return existing;
            }
            acquiredToken.set(newToken);
            return new Entry(nowNanos + windowNanos, newToken);
        });
        return acquiredToken.get();
    }

    @Override
    /** 方法说明：下游瞬时失败时立即移除内存防抖指纹，允许客户端立刻重试。 */
    public void release(String fingerprint) {
        if (fingerprint != null && !fingerprint.isBlank()) {
            cache.invalidate(fingerprint);
        }
    }

    @Override
    /** 方法说明：仅当缓存持锁令牌仍等于 {@code ownerToken} 时移除，防止慢请求误删后续新请求锁。 */
    public void release(String fingerprint, String ownerToken) {
        if (fingerprint == null || fingerprint.isBlank() || ownerToken == null || "bypass".equals(ownerToken)) {
            return;
        }
        cache.asMap().computeIfPresent(fingerprint, (ignored, existing) ->
                ownerToken.equals(existing.token()) ? null : existing);
    }
}
