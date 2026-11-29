/** 模块说明：异步流转（ASYNC）激活意图的恢复扫描器。 */
package com.workflow.runtime.kernel;

import com.workflow.persistence.mapper.ActivationIntentMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 激活意图恢复扫描器：周期领取"待处理/可重试"的激活意图并按实例补投异步驱动。
 *
 * <p>为什么需要它：激活意图随决策单元 WAL 落库后，正常情况下由提交器在 WAL 确认后
 * 即时触发续跑（毫秒级）；但以下场景必须由本扫描器兜底：</p>
 * <ul>
 *   <li>即时触发入队失败（停机/分片队列满）——意图行仍在表中等待；</li>
 *   <li>进程在"决策单元已提交、续跑未完成"之间崩溃——重启后表内残留 PENDING 行；</li>
 *   <li>续跑段处理失败进入 ERROR 退避——到达 next_retry_at 后重新补投；</li>
 *   <li>多节点部署下意图被写入其他节点分片——本节点扫描统一收敛。</li>
 * </ul>
 *
 * <p>领取语义：只按实例 ID 补投（triggerAsyncContinuation 会把处理任务投入该实例的
 * 分片队列，串行执行），实际的 PENDING→PROCESSING 抢占由异步驱动内的 CAS 完成——
 * 即时触发与恢复扫描并发时不会重复执行。</p>
 */
public class AsyncContinuationRecovery implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(AsyncContinuationRecovery.class);

    private final KernelCommandSubmitter submitter;
    private final ActivationIntentMapper mapper;
    private final ScheduledExecutorService pollExecutor = Executors.newSingleThreadScheduledExecutor();

    /** 方法说明：注入提交器与意图 Mapper，准备周期扫描。 */
    public AsyncContinuationRecovery(KernelCommandSubmitter submitter, ActivationIntentMapper mapper) {
        this.submitter = submitter;
        this.mapper = mapper;
    }

    /** 方法说明：启动周期扫描线程，按固定间隔补投待处理/可重试的激活意图。 */
    public void start(long scanIntervalMs) {
        // 安全外壳：任何未捕获异常/错误都不允许终止周期任务（scheduleAtFixedRate 抛出即永久取消）
        pollExecutor.scheduleAtFixedRate(
                () -> {
                    try {
                        scanOnce(200);
                    } catch (Throwable error) {
                        log.error("激活意图恢复扫描发生未捕获异常（周期任务继续运行）", error);
                    }
                },
                Math.max(1, scanIntervalMs),
                Math.max(1, scanIntervalMs),
                TimeUnit.MILLISECONDS);
    }

    /** 方法说明：单轮扫描——领取可重试实例 ID（PENDING + 已过退避期的 ERROR）并逐个补投。 */
    public void scanOnce(int limit) {
        if (mapper == null) {
            return;
        }
        try {
            List<Long> instanceIds = mapper.selectRetryableInstanceIds(limit, LocalDateTime.now());
            if (instanceIds.isEmpty()) {
                return;
            }
            for (Long instanceId : instanceIds) {
                submitter.triggerAsyncContinuation(instanceId);
            }
            log.debug("激活意图恢复扫描补投 instanceCount={} limit={}", instanceIds.size(), limit);
        } catch (Exception error) {
            // 扫描失败不能中断周期任务；下一轮会重新领取，正确性由意图表状态兜底
            log.warn("激活意图恢复扫描失败，等待下一轮 error={}", error.getMessage());
        }
    }

    /** 方法说明：关闭扫描线程，进程退出时调用。 */
    @Override
    public void close() {
        pollExecutor.shutdownNow();
    }
}