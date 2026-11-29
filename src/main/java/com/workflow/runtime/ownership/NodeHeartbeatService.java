/** 模块说明：节点心跳服务——启动抢占 + 周期续约，阻止同 nodeId 双实例运行。 */
package com.workflow.runtime.ownership;

import com.workflow.persistence.mapper.NodeHeartbeatMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 节点心跳服务。
 *
 * <p><b>解决什么问题</b>：静态分片下，两个进程配置同一 nodeId 会同时消费同一分片，
 * 导致同一实例的命令被双执行（重复建任务、审计重复）——乐观锁只能部分兜底。
 * 本服务用 DB 心跳做轻量互斥（不引入 ZK/etcd）：</p>
 * <ol>
 *   <li>启动：CAS 抢占"心跳已过期"的行或首次插入；两者都失败说明同 nodeId 节点仍存活
 *       （{@code leaseSeconds} 内有心跳）→ 抛异常终止启动（fail-fast）；</li>
 *   <li>运行：每 {@code heartbeatIntervalSeconds} 续约一次；</li>
 *   <li>优雅停机：close() 主动删除心跳行，正常重启立即可用（无需等租约）；</li>
 *   <li>宕机（未走 close）：心跳过期后同 nodeId 可被新进程接管（无需人工清理）。</li>
 * </ol>
 */
public class NodeHeartbeatService implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(NodeHeartbeatService.class);

    private final NodeHeartbeatMapper mapper;
    private final int nodeId;
    private final long leaseSeconds;
    private final long heartbeatIntervalSeconds;
    private final String nodeInfo;
    private final ScheduledExecutorService heartbeatExecutor =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "node-heartbeat");
                thread.setDaemon(true);
                return thread;
            });

    /** 方法说明：创建心跳服务（租约默认 30 秒，续约间隔 10 秒）。 */
    public NodeHeartbeatService(NodeHeartbeatMapper mapper, int nodeId, String nodeInfo) {
        this(mapper, nodeId, nodeInfo, 30L, 10L);
    }

    /** 方法说明：创建心跳服务并指定租约/续约间隔。 */
    public NodeHeartbeatService(NodeHeartbeatMapper mapper, int nodeId, String nodeInfo,
                                long leaseSeconds, long heartbeatIntervalSeconds) {
        if (mapper == null) {
            throw new IllegalArgumentException("mapper is required");
        }
        if (leaseSeconds <= 0 || heartbeatIntervalSeconds <= 0) {
            throw new IllegalArgumentException("leaseSeconds and heartbeatIntervalSeconds must be positive");
        }
        this.mapper = mapper;
        this.nodeId = nodeId;
        this.nodeInfo = nodeInfo == null ? "" : nodeInfo;
        this.leaseSeconds = leaseSeconds;
        this.heartbeatIntervalSeconds = heartbeatIntervalSeconds;
    }

    /**
     * 方法说明：启动心跳——先抢占注册（同 nodeId 冲突则 fail-fast），再启动周期续约。
     *
     * @throws IllegalStateException 同 nodeId 的节点仍存活时抛出（阻止双实例运行）
     */
    public void start() {
        LocalDateTime staleBefore = LocalDateTime.now().minusSeconds(leaseSeconds);
        int acquired = mapper.tryAcquire(nodeId, nodeInfo, staleBefore);
        if (acquired == 0) {
            int inserted = mapper.tryInsert(nodeId, nodeInfo);
            if (inserted == 0) {
                LocalDateTime lastSeen = mapper.lastSeen(nodeId);
                throw new IllegalStateException("节点编号冲突：nodeId=" + nodeId
                        + " 已有存活实例（最近心跳 " + lastSeen + "，租约 " + leaseSeconds + " 秒）。"
                        + "请为每个实例配置唯一的 workflow.node-id，或等待旧实例心跳过期后重启");
            }
        }
        log.info("节点心跳注册成功 nodeId={} leaseSeconds={} nodeInfo={}", nodeId, leaseSeconds, nodeInfo);
        heartbeatExecutor.scheduleAtFixedRate(this::renewQuietly,
                heartbeatIntervalSeconds, heartbeatIntervalSeconds, TimeUnit.SECONDS);
    }

    /** 方法说明：周期续约；失败只记 WARN（心跳过期会阻止新节点误接管，续约恢复后自动继续）。 */
    private void renewQuietly() {
        try {
            mapper.renew(nodeId);
        } catch (RuntimeException error) {
            log.warn("节点心跳续约失败 nodeId={} error={}", nodeId, error.getMessage());
        }
    }

    @Override
    /** 方法说明：优雅停机：停止续约并删除心跳行——正常重启无需等待 30 秒租约；
     * 删除失败只记 WARN（心跳会自然过期，不阻塞停机）。 */
    public void close() {
        heartbeatExecutor.shutdownNow();
        try {
            mapper.release(nodeId);
            log.info("节点心跳已释放 nodeId={}", nodeId);
        } catch (RuntimeException error) {
            log.warn("节点心跳释放失败（将由租约过期接管） nodeId={} error={}", nodeId, error.getMessage());
        }
    }
}