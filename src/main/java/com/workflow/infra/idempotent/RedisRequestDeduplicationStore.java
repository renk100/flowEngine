/** 模块说明：基于 Redis SET NX PX 的跨节点短窗口请求防抖存储，Redis 异常时降级到本地缓存。 */
package com.workflow.infra.idempotent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 多节点共享的请求指纹防抖存储：先查本地快速防抖，未拦截再通过 Redis SET NX PX 实现跨网关防重。
 * Redis 异常时进入 5 秒冷却期直走本地兜底，避免每个请求重复等待连接超时。
 */
public class RedisRequestDeduplicationStore implements RequestDeduplicationStore {
    private static final Logger log = LoggerFactory.getLogger(RedisRequestDeduplicationStore.class);
    private static final String KEY_PREFIX = "workflow:dedup:";
    private static final long REDIS_COOLDOWN_NANOS = TimeUnit.SECONDS.toNanos(5);
    private static final DefaultRedisScript<Long> COMPARE_AND_DELETE_SCRIPT = createCompareAndDeleteScript();

    private final StringRedisTemplate redisTemplate;
    private final InMemoryRequestDeduplicationStore localFallback;
    private volatile long skipRedisUntilNanos;

    /** 方法说明：创建支持本地快速拦截与降级兜底的 Redis 请求防抖存储。 */
    public RedisRequestDeduplicationStore(StringRedisTemplate redisTemplate,
                                          InMemoryRequestDeduplicationStore localFallback) {
        if (redisTemplate == null) {
            throw new IllegalArgumentException("redisTemplate is required");
        }
        if (localFallback == null) {
            throw new IllegalArgumentException("localFallback is required");
        }
        this.redisTemplate = redisTemplate;
        this.localFallback = localFallback;
    }

    @Override
    /** 方法说明：本地未拦截时向 Redis 原子抢占短窗口键；Redis 不可用时降级放行由本地缓存承担。 */
    public boolean tryAcquire(String fingerprint, Duration window) {
        return tryAcquireToken(fingerprint, window) != null;
    }

    @Override
    /** 方法说明：抢占本地与 Redis 防重窗口并返回唯一持锁令牌，远端未抢到时精确回滚本地锁。 */
    public String tryAcquireToken(String fingerprint, Duration window) {
        // 非法指纹或窗口直接放行，避免空键/零窗口占用防重存储
        if (fingerprint == null || fingerprint.isBlank()
                || window == null || window.isZero() || window.isNegative()) {
            return "bypass";
        }
        // 先抢占本机窗口做快速拦截，未抢到立即拒绝
        String ownerToken = localFallback.tryAcquireToken(fingerprint, window);
        if (ownerToken == null) {
            return null;
        }
        long now = System.nanoTime();
        if (now < skipRedisUntilNanos) {
            return ownerToken;
        }
        try {
            // 再向 Redis 原子 SET NX PX 抢占跨节点窗口
            Boolean acquired = redisTemplate.opsForValue()
                    .setIfAbsent(KEY_PREFIX + fingerprint, ownerToken, window);
            if (Boolean.TRUE.equals(acquired)) {
                return ownerToken;
            }
            // 远端已被其他请求占用时精确回滚本地锁，避免误拦截
            localFallback.release(fingerprint, ownerToken);
            return null;
        } catch (RuntimeException error) {
            // Redis 异常进入冷却期并放行本次请求，由本地窗口继续承担防抖
            long previousUntil = skipRedisUntilNanos;
            skipRedisUntilNanos = now + REDIS_COOLDOWN_NANOS;
            if (now >= previousUntil) {
                log.warn("请求防抖 Redis 不可用，切换为本机窗口防抖（冷却 5s 后重试） error={}", error.getMessage());
            }
            return ownerToken;
        }
    }

    @Override
    /** 方法说明：下游瞬时失败时同步清理本地与 Redis 防抖键，避免阻断合法立即重试。 */
    public void release(String fingerprint) {
        if (fingerprint == null || fingerprint.isBlank()) {
            return;
        }
        localFallback.release(fingerprint);
        long now = System.nanoTime();
        if (now < skipRedisUntilNanos) {
            return;
        }
        try {
            redisTemplate.delete(KEY_PREFIX + fingerprint);
        } catch (RuntimeException error) {
            long previousUntil = skipRedisUntilNanos;
            skipRedisUntilNanos = now + REDIS_COOLDOWN_NANOS;
            if (now >= previousUntil) {
                log.warn("释放请求防抖 Redis 键失败，进入 5s 冷却期 error={}", error.getMessage());
            }
        }
    }

    @Override
    /** 方法说明：按唯一持锁令牌原子 Compare-And-Delete 释放本地与 Redis 防抖锁，杜绝误删新请求锁。 */
    public void release(String fingerprint, String ownerToken) {
        if (fingerprint == null || fingerprint.isBlank() || ownerToken == null || "bypass".equals(ownerToken)) {
            return;
        }
        localFallback.release(fingerprint, ownerToken);
        long now = System.nanoTime();
        if (now < skipRedisUntilNanos) {
            return;
        }
        try {
            redisTemplate.execute(COMPARE_AND_DELETE_SCRIPT, List.of(KEY_PREFIX + fingerprint), ownerToken);
        } catch (RuntimeException error) {
            long previousUntil = skipRedisUntilNanos;
            skipRedisUntilNanos = now + REDIS_COOLDOWN_NANOS;
            if (now >= previousUntil) {
                log.warn("按令牌释放请求防抖 Redis 键失败，进入 5s 冷却期 error={}", error.getMessage());
            }
        }
    }

    /** 方法说明：创建比较持有令牌一致后删除键的 Lua 脚本。 */
    private static DefaultRedisScript<Long> createCompareAndDeleteScript() {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setScriptText("if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end");
        script.setResultType(Long.class);
        return script;
    }
}
