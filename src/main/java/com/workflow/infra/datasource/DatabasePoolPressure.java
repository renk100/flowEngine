/** 模块说明：读取 Hikari 连接池运行状态，并把数据库池高水位转换为入口背压信号。 */
package com.workflow.infra.datasource;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;

/**
 * 数据库连接池压力探针。
 *
 * 设计说明：只读取 Hikari 的内存状态，不在命令热路径执行 SQL；连接池达到高水位时
 * 快速拒绝可重试命令，避免 Worker 继续堆积并最终把连接等待扩散到整个进程。
 */
public final class DatabasePoolPressure {
    private final HikariDataSource dataSource;
    private final double highWatermark;

    /** 方法说明：创建 Hikari 池压力探针，高水位必须位于 0 到 1 之间。 */
    public DatabasePoolPressure(HikariDataSource dataSource, double highWatermark) {
        if (dataSource == null) {
            throw new IllegalArgumentException("dataSource is required");
        }
        if (highWatermark <= 0 || highWatermark > 1) {
            throw new IllegalArgumentException("highWatermark must be in (0, 1]");
        }
        this.dataSource = dataSource;
        this.highWatermark = highWatermark;
    }

    /** 方法说明：连接池活跃连接达到高水位且已有等待线程时触发背压。
     * 高水位必须按池容量上限计算：Hikari 按需增长连接（min-idle 起步），
     * 若与当前 total 比较，增长期的短暂等待会被误判为耗尽，导致命令在池未扩容前被批量拒绝。 */
    public boolean isBackpressured() {
        HikariPoolMXBean pool = dataSource.getHikariPoolMXBean();
        if (pool == null) {
            return false;
        }
        int capacity = Math.max(1, dataSource.getMaximumPoolSize());
        int highWatermarkActive = Math.max(1, (int) Math.ceil(capacity * highWatermark));
        return pool.getThreadsAwaitingConnection() > 0
                && pool.getActiveConnections() >= highWatermarkActive;
    }

    /** 方法说明：返回连接池当前状态，供运行时指标采集。 */
    public Snapshot snapshot() {
        HikariPoolMXBean pool = dataSource.getHikariPoolMXBean();
        if (pool == null) {
            return new Snapshot(0, 0, 0, 0);
        }
        return new Snapshot(pool.getActiveConnections(), pool.getIdleConnections(),
                pool.getTotalConnections(), pool.getThreadsAwaitingConnection());
    }

    /** Hikari 连接池状态快照。 */
    public record Snapshot(int active, int idle, int total, int waiting) {
    }
}
