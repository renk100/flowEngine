/** 模块说明：流程引擎源码文件 JobScheduler.java。 */
package com.workflow.job;

import com.workflow.common.Constants;
import com.workflow.persistence.entity.ScheduledJobEntity;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.ArrayList;
import java.util.TreeMap;
import com.workflow.runtime.ownership.ShardOwnership;
import tools.jackson.databind.ObjectMapper;


/**
 * Unified scheduler for timeout, reconcile, retry, compensation, and cleanup jobs.
 *
 * <p>领取语义：CAS 抢占（status IN (0,3) → RUNNING）保证多实例不重复执行；
 * 领取时写 claimed_at 租约，节点在"领取后、执行完成前"崩溃的任务由周期回收
 * （reclaimStaleClaims）重置为 PENDING 重新调度，修复"卡 RUNNING 永久丢失"的缺陷。</p>
 */
public class JobScheduler implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(JobScheduler.class);
    /** 租约回收扫描节流间隔：避免每轮轮询都执行回收 UPDATE。 */
    private static final long RECLAIM_INTERVAL_MS = 30_000L;
    /** 默认领取租约秒数：超时任务处理器会派发命令，通常秒级完成；300 秒兜底长任务。 */
    private static final long DEFAULT_CLAIM_LEASE_SECONDS = 300L;
    private final ScheduledJobRepository repository;
    private final Map<String, JobHandler> handlers;
    /** 领取租约秒数：超过该时长仍 RUNNING 的任务视为节点崩溃残留，回收重调度。 */
    private final long claimLeaseSeconds;
    /** 分片归属（多节点部署注入）：只执行本节点归属实例的超时任务，未注入时不过滤。 */
    private volatile ShardOwnership shardOwnership;
    /** 用于解析任务 payload 中的 instanceId（归属过滤需要）；缺失时不过滤。 */
    private volatile ObjectMapper objectMapper;
    private final ScheduledExecutorService pollExecutor = Executors.newSingleThreadScheduledExecutor();
    /** 上次回收扫描时间（毫秒），用于 30 秒节流。 */
    private volatile long lastReclaimAt = 0L;

/** 方法说明：注入任务仓库和处理器映射，准备后台任务调度（租约默认 300 秒）。 */
    public JobScheduler(ScheduledJobRepository repository, Map<String, JobHandler> handlers) {
        this(repository, handlers, DEFAULT_CLAIM_LEASE_SECONDS);
    }

/** 方法说明：注入任务仓库、处理器映射与领取租约秒数，准备后台任务调度。 */
    public JobScheduler(ScheduledJobRepository repository, Map<String, JobHandler> handlers,
                        long claimLeaseSeconds) {
        if (claimLeaseSeconds <= 0) {
            throw new IllegalArgumentException("claimLeaseSeconds must be positive");
        }
        this.repository = repository;
        this.handlers = Map.copyOf(handlers);
        this.claimLeaseSeconds = claimLeaseSeconds;
    }

    /** 方法说明：注入归属计算器与 JSON 解析器（多节点过滤超时任务归属；单节点可不注入）。 */
    public void setOwnershipFilter(ShardOwnership ownership,
                                   ObjectMapper mapper) {
        this.shardOwnership = ownership;
        this.objectMapper = mapper;
    }

    /** 方法说明：判断超时任务是否属于本节点（payload.instanceId → 分片归属）；
     * payload 不可解析时不拦截（宁可重复执行由命令幂等收敛，也不静默丢超时）。 */
    private boolean isLocalJob(ScheduledJobEntity job) {
        ShardOwnership ownership = this.shardOwnership;
        ObjectMapper mapper = this.objectMapper;
        if (ownership == null || mapper == null || job.getPayloadJson() == null) {
            return true;
        }
        try {
            Long instanceId = mapper.readTree(job.getPayloadJson()).path("instanceId").asLong(0L);
            return instanceId <= 0L || ownership.isLocalOwner(instanceId);
        } catch (Exception error) {
            return true;
        }
    }

    /** 方法说明：启动后台任务轮询线程，持续领取并处理到期任务。 */
    public void start() {
        // 安全外壳：任何未捕获异常/错误都不允许终止周期任务（scheduleAtFixedRate 抛出即永久取消）
        pollExecutor.scheduleAtFixedRate(
                () -> {
                    try {
                        pollOnce(100);
                    } catch (Throwable error) {
                        log.error("Job 调度轮询发生未捕获异常（周期任务继续运行）", error);
                    }
                },
                0,
                Constants.JOB_POLL_INTERVAL_MS,
                TimeUnit.MILLISECONDS);
    }

/** 方法说明：领取一批到期任务，执行处理器并按结果分组批量更新状态，避免逐条 UPDATE。 */
    public void pollOnce(int limit) {
        // 先回收超时未完成的领取（节点崩溃残留）——30 秒节流，不拖慢正常轮询
        reclaimStaleClaimsIfDue();
        List<ScheduledJobEntity> dueJobs = repository.selectDue(limit, LocalDateTime.now());
        // 多节点：非归属实例的超时任务不处理也不标终态，留给 owner 节点下一轮领取
        if (shardOwnership != null) {
            dueJobs = dueJobs.stream().filter(this::isLocalJob).toList();
        }
        log.debug("Job Scheduler 扫描到期任务 count={} limit={}", dueJobs.size(), limit);
        List<Long> done = new ArrayList<>();
        Map<Integer, List<Long>> retryByAttempt = new TreeMap<>();
        List<Long> abandoned = new ArrayList<>();
        // 逐任务执行处理器并归类成功/重试/放弃，随后按类别批量更新状态
        for (ScheduledJobEntity job : dueJobs) {
            JobHandler handler = handlers.get(job.getJobType());
            if (handler == null) {
                log.error("找不到 Job Handler，任务标记为 abandoned jobId={} jobType={}", job.getId(), job.getJobType());
                abandoned.add(job.getId());
                continue;
            }
            JobResult result;
            try {
                result = handler.execute(job);
            } catch (RuntimeException error) {
                result = JobResult.failure();
            }
            if (result.isSuccess()) {
                done.add(job.getId());
            } else if (job.getAttemptCount() < job.getMaxAttempts()) {
                retryByAttempt.computeIfAbsent(job.getAttemptCount(), ignored -> new ArrayList<>())
                        .add(job.getId());
                log.warn("Job 执行失败，已安排重试 jobId={} attempt={}/{}", job.getId(),
                        job.getAttemptCount() + 1, job.getMaxAttempts());
            } else {
                abandoned.add(job.getId());
                log.error("Job 达到最大重试次数，标记为 abandoned jobId={} jobType={}", job.getId(), job.getJobType());
            }
        }
        repository.markDoneBatch(done);
        // 按尝试次数分组批量安排重试：每组共用同一 backoff，既保持退避语义又避免逐条 UPDATE。
        retryByAttempt.forEach((attemptCount, ids) ->
                repository.scheduleRetryBatch(ids, backoff(attemptCount)));
        repository.markAbandonedBatch(abandoned);
    }

/** 方法说明：根据重试次数计算下一次执行时间。 */
    private LocalDateTime backoff(int attemptCount) {
        long seconds = Math.min(300, (long) Math.pow(2, attemptCount) * 5);
        return LocalDateTime.now().plusSeconds(seconds);
    }

    /**
     * 方法说明：周期回收超时未完成的领取（节点在"领取后、执行完成前"崩溃的 RUNNING 残留），
     * 重置为 PENDING 由后续轮询重新调度。
     *
     * <p>为什么需要：领取与执行分离后，进程崩溃会在 DB 留下 RUNNING 行；没有回收则
     * 超时任务永久不再执行（历史缺陷：selectDue 只选 0/3，RUNNING 无人接管）。</p>
     */
    private void reclaimStaleClaimsIfDue() {
        long now = System.currentTimeMillis();
        if (now - lastReclaimAt < RECLAIM_INTERVAL_MS) {
            return;
        }
        lastReclaimAt = now;
        try {
            int reclaimed = repository.reclaimStaleClaims(
                    LocalDateTime.now().minusSeconds(claimLeaseSeconds));
            if (reclaimed > 0) {
                log.warn("调度任务回收超时未完成领取，重置为 PENDING 重新调度 reclaimed={} leaseSeconds={}",
                        reclaimed, claimLeaseSeconds);
            }
        } catch (RuntimeException error) {
            // 回收失败不影响正常调度；下一轮（30 秒后）重试
            log.warn("调度任务领取回收失败，等待下一轮 error={}", error.getMessage());
        }
    }

    @Override
/** 方法说明：停止后台任务轮询线程，释放调度器资源。 */
    public void close() {
        pollExecutor.shutdownNow();
    }
}
