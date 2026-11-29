/** 模块说明：实现基于 Caffeine 的 L1 Token 缓存，无锁读 + 容量淘汰。 */
package com.workflow.runtime.cache;

import com.workflow.runtime.model.ExecutionToken;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * L1 进程内缓存，用于热点 Token 对象。
 *
 * 设计说明：
 * - Caffeine Window-TinyLFU 近似 LRU：读路径无锁，命中刷新访问频率，淘汰只影响命中率。
 * - 容量上限防御Token 快照无限增长；TTL 兜底回收长期不访问的 Token。
 * - 淘汰只影响性能（下次从 DB/路由重建），不影响正确性。
 */
public class L1ExecutionTokenCache implements ExecutionTokenCache {
    private final Cache<Long, ExecutionToken> cache;
    /** 写入维护计数，避免大容量缓存每次 put 都执行完整 cleanUp。 */
    private final AtomicInteger writesSinceMaintenance = new AtomicInteger();
    /** 小缓存保持逐次收敛，大缓存按小窗口批量维护，控制瞬时超额条目数量。 */
    private final int maintenanceInterval;

    /** 方法说明：初始化指定容量的 L1 Token 缓存（默认 30 分钟 TTL 兜底）。 */
    public L1ExecutionTokenCache(int maxEntries) {
        this(maxEntries, Duration.ofMinutes(30));
    }

    /** 方法说明：初始化指定容量与 TTL 的 L1 缓存，供测试与生产调优。 */
    public L1ExecutionTokenCache(int maxEntries, Duration ttl) {
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive");
        }
        this.cache = Caffeine.newBuilder()
                .maximumSize(maxEntries)
                .expireAfterWrite(ttl)
                .build();
        this.maintenanceInterval = Math.max(1, Math.min(64, maxEntries / 1024));
    }

    /**
     * 方法说明：写入 ExecutionToken 快照。
     *
     * Caffeine 会在写入路径按需维护 Window-TinyLFU；这里不再对每条快照强制
     * {@code cleanUp()}，避免审批/Fork 一次写入多个 Token 时把完整缓存维护
     * 成本放进 Worker 核心路径。容量精确收敛由 {@link #size()} 的观测路径负责，
     * 淘汰只影响命中率，不影响 WAL/数据库正确性。
     */
    @Override
    public void put(ExecutionToken token) {
        if (token == null) {
            throw new IllegalArgumentException("token is required");
        }
        put(token.tokenId(), token);
    }

    /** 方法说明：以显式键写入快照（执行 ID 或实例 ID），写入维护策略与 {@link #put(ExecutionToken)} 一致。 */
    @Override
    public void put(long key, ExecutionToken token) {
        cache.put(key, token);
        if (writesSinceMaintenance.incrementAndGet() >= maintenanceInterval) {
            writesSinceMaintenance.set(0);
            cache.cleanUp();
        }
    }

    /** 方法说明：读取 ExecutionToken 快照（Caffeine 无锁读，命中刷新访问频率）。 */
    @Override
    public Optional<ExecutionToken> get(long tokenId) {
        return Optional.ofNullable(cache.getIfPresent(tokenId));
    }

    /** 方法说明：从 L1 缓存移除 ExecutionToken 快照。 */
    @Override
    public void remove(long tokenId) {
        cache.invalidate(tokenId);
    }

    /** 方法说明：返回当前 L1 缓存对象数量（Caffeine 估算，用于指标观测）。 */
    @Override
    public int size() {
        // 观测和容量断言需要收敛一次延迟维护；热读/写路径不执行全量清理。
        cache.cleanUp();
        return (int) cache.estimatedSize();
    }
}
