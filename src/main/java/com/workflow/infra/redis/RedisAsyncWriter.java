/** 模块说明：独立 Lettuce 客户端（集群/单机自适应）的异步 fire-and-forget 写器，专供派生缓存批量落 Redis。 */
package com.workflow.infra.redis;

import io.lettuce.core.RedisURI;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.async.RedisAdvancedClusterAsyncCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.time.Duration;

/**
 * 独立连接的异步写器。
 *
 * 设计说明：
 * - 路由索引与幂等结果 Redis 副本属于可重建派生数据，写入不需要同步确认；
 *   共享连接在命令并发下被串行化（executePipelined 实测 200 SET 2.3s），
 *   独立连接 + 原生异步命令可在微秒级发出，不阻塞调用线程。
 * - 全部命令为单 key 操作，redis-cluster 安全（客户端自动按 slot 路由）。
 * - 配置了 spring.data.redis.cluster.nodes 走集群客户端，否则走单机客户端。
 * - 失败不重试：本地缓存/DB 为事实源，副本可被后续写入覆盖。
 * - <b>懒连接 + 退避</b>：构造不建立连接——Redis 不可用时应用仍能启动（派生缓存自动降级），
 *   首次写入才连接；连接失败按退避窗口丢弃写入并 WARN，恢复后自动重连（Lettuce watchdog）。
 */
public final class RedisAsyncWriter implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(RedisAsyncWriter.class);
    /** 连接失败后的退避窗口：窗口内写入直接丢弃（派生数据可重建），避免每写一次就试连风暴。 */
    private static final long RECONNECT_BACKOFF_MS = 5_000L;

    private final org.springframework.boot.data.redis.autoconfigure.DataRedisProperties properties;
    private final Object connectLock = new Object();
    /** 已建立的客户端与命令通道；null 表示尚未连接（懒初始化）。 */
    private volatile AutoCloseable client;
    private volatile Commands commands;
    /** 下次允许尝试连接的时间（毫秒），退避窗口内直接丢弃写入。 */
    private volatile long nextAttemptAtMs = 0L;
    /** 是否曾发生过连接失败或降级：区分“启动后首次懒连接”与“故障后重连恢复”。 */
    private volatile boolean degraded = false;

    /** 命令通道快照：单通道覆盖 string/set/key 全部命令（standalone 与 cluster 实现同一接口）。 */
    private record Commands(io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands<byte[], byte[]> channel) {
    }

    /** 连接结果：客户端句柄 + 命令通道（构造完成后一次性转正，避免中间态泄漏）。 */
    private record Connection(AutoCloseable client, Commands commands) {
    }

    /** 方法说明：保存配置；连接延迟到首次写入时建立（Redis 不可用不影响应用启动）。 */
    public RedisAsyncWriter(org.springframework.boot.data.redis.autoconfigure.DataRedisProperties properties) {
        if (properties == null) {
            throw new IllegalArgumentException("redis properties are required");
        }
        this.properties = properties;
    }

    /** 方法说明：获取（必要时建立）命令通道；连接失败进入退避窗口并返回 null（调用方丢弃写入）。 */
    private Commands commands() {
        // 快路径无锁读取已建连接；连接失败退避窗口内直接丢弃写入
        Commands current = commands;
        if (current != null) {
            return current;
        }
        if (System.currentTimeMillis() < nextAttemptAtMs) {
            return null;
        }
        // 双重检查加锁建立连接，成功时一次性发布客户端与命令通道
        synchronized (connectLock) {
            if (commands != null) {
                return commands;
            }
            if (System.currentTimeMillis() < nextAttemptAtMs) {
                return null;
            }
            try {
                Connection connection = connect();
                this.client = connection.client();
                this.commands = connection.commands();
                if (degraded) {
                    degraded = false;
                    log.info("Redis 异步写客户端已重连（派生缓存写入恢复）");
                } else {
                    log.info("Redis 异步写客户端已连接");
                }
                return connection.commands();
            } catch (RuntimeException error) {
                // 连接失败进入退避窗口并返回 null，由调用方丢弃本次派生数据写入
                degraded = true;
                nextAttemptAtMs = System.currentTimeMillis() + RECONNECT_BACKOFF_MS;
                log.warn("Redis 异步写客户端连接失败，派生缓存写入暂不可用（{}ms 后重试）: {}",
                        RECONNECT_BACKOFF_MS, error.getMessage());
                return null;
            }
        }
    }

    /** 方法说明：按配置建立连接（集群/单机自适应）。 */
    private Connection connect() {
        List<String> nodes = properties.getCluster() == null ? null : properties.getCluster().getNodes();
        if (nodes != null && !nodes.isEmpty()) {
            List<RedisURI> uris = nodes.stream()
                    .map(node -> RedisURI.create("redis://" + node))
                    .toList();
            RedisClusterClient clusterClient = RedisClusterClient.create(uris);
            RedisAdvancedClusterAsyncCommands<byte[], byte[]> clusterAsync =
                    clusterClient.connect(ByteArrayCodec.INSTANCE).async();
            return new Connection(clusterClient, new Commands(clusterAsync));
        }
        RedisURI.Builder builder = RedisURI.Builder.redis(properties.getHost(), properties.getPort());
        if (properties.getPassword() != null && !properties.getPassword().isEmpty()) {
            builder.withPassword(properties.getPassword().toCharArray());
        }
        io.lettuce.core.RedisClient standalone = io.lettuce.core.RedisClient.create(builder.build());
        io.lettuce.core.api.async.RedisAsyncCommands<byte[], byte[]> standaloneAsync =
                standalone.connect(ByteArrayCodec.INSTANCE).async();
        return new Connection(standalone, new Commands(standaloneAsync));
    }

    /** 方法说明：异步 SET（fire-and-forget，无过期——仅限路由等长期派生数据）。 */
    public void set(String key, String value) {
        Commands channel = commands();
        if (channel == null) {
            return;
        }
        try {
            channel.channel().set(key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8));
        } catch (RuntimeException error) {
            degrade(channel, error);
        }
    }

    /** 方法说明：异步 SET 带 TTL（fire-and-forget，幂等记录等短期数据必须带过期，
     * 否则以命令速率无限累积键导致 Redis 内存膨胀）。 */
    public void set(String key, String value, Duration ttl) {
        Commands channel = commands();
        if (channel == null) {
            return;
        }
        try {
            channel.channel().setex(key.getBytes(StandardCharsets.UTF_8), ttl.toSeconds(),
                    value.getBytes(StandardCharsets.UTF_8));
        } catch (RuntimeException error) {
            degrade(channel, error);
        }
    }

    /** 方法说明：异步 SADD（fire-and-forget）。 */
    public void sadd(String key, String value) {
        Commands channel = commands();
        if (channel == null) {
            return;
        }
        try {
            channel.channel().sadd(key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8));
        } catch (RuntimeException error) {
            degrade(channel, error);
        }
    }

    /** 方法说明：异步 SREM（fire-and-forget，活动节点终态时移除，防止集合只增不减）。 */
    public void srem(String key, String value) {
        Commands channel = commands();
        if (channel == null) {
            return;
        }
        try {
            channel.channel().srem(key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8));
        } catch (RuntimeException error) {
            degrade(channel, error);
        }
    }

    /** 方法说明：异步 DEL（fire-and-forget，实例终态时回收活动节点集合键）。 */
    public void del(String key) {
        Commands channel = commands();
        if (channel == null) {
            return;
        }
        try {
            // del(K...) 的 K=byte[]，需显式包装为二维数组（单元素 varargs）
            channel.channel().del(new byte[][]{key.getBytes(StandardCharsets.UTF_8)});
        } catch (RuntimeException error) {
            degrade(channel, error);
        }
    }

    /** 方法说明：命令同步异常（连接已断）时丢弃当前连接并进入退避，下次写入重新建连。 */
    private void degrade(Commands channel, RuntimeException error) {
        synchronized (connectLock) {
            if (commands == channel) {
                commands = null;
                closeQuietly(client);
                client = null;
                degraded = true;
                nextAttemptAtMs = System.currentTimeMillis() + RECONNECT_BACKOFF_MS;
            }
        }
        log.warn("Redis 异步写失败，连接已降级（{}ms 后重试）: {}", RECONNECT_BACKOFF_MS, error.getMessage());
    }

    /** 方法说明：关闭 Redis 异步写客户端并清空连接状态。 */
    @Override
    public void close() {
        closeQuietly(client);
        client = null;
        commands = null;
    }

    /** 方法说明：安静关闭客户端，失败只记日志（关闭路径不抛异常）。 */
    private void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception error) {
            log.warn("Redis 异步写客户端关闭失败", error);
        }
    }
}