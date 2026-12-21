/** 模块说明：提供控制台总览页精确聚合统计接口（覆盖索引 + 并行查询 + 后台异步刷新缓存）。 */
package com.workflow.api.controller;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.workflow.api.dto.ApiResponse;
import com.workflow.common.InstanceStatusCodec;
import com.workflow.common.enums.TaskStatus;
import com.workflow.persistence.mapper.ActivationIntentMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.runtime.cache.PendingTaskFeed;
import com.workflow.tenant.TenantContext;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 控制台总览统计接口。
 *
 * <p>性能与一致性设计：</p>
 * <ul>
 *   <li>数据来源为租户隔离的覆盖索引 {@code COUNT(*) GROUP BY status} 精确聚合，不受列表 {@code LIMIT} 截断，
 *       且不引入易在 WAL 重放/批量作废时漂移的增量计数表。</li>
 *   <li>单次 DB 聚合时将 {@code process_instance} 与 {@code task_instance} 两张大表的覆盖索引扫描并行执行，
 *       缩短首次冷查询耗时。</li>
 *   <li>采用 Caffeine {@code LoadingCache} 的 {@code refreshAfterWrite(10s)} + {@code expireAfterWrite(10m)}：
 *       启动就绪后异步预热默认租户，后续请求全部毫秒级直接命中内存，过期刷新在后台单飞（single-flight）异步完成，
 *       不再同步阻塞总览页面。{@code pendingFeedSize} 每次实时读取内存索引。</li>
 * </ul>
 */
@RestController
@RequestMapping("/api/v1/overview")
public class OverviewController implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(OverviewController.class);
    private static final Duration REFRESH_AFTER_WRITE = Duration.ofSeconds(10);
    private static final Duration EXPIRE_AFTER_WRITE = Duration.ofMinutes(10);

    private final WorkflowInstanceMapper instanceMapper;
    private final TaskInstanceMapper taskMapper;
    private final ActivationIntentMapper activationIntentMapper;
    private final PendingTaskFeed pendingTaskFeed;
    private final ExecutorService refreshExecutor;
    private final ExecutorService queryExecutor;
    private final LoadingCache<String, OverviewStats> statsCache;

    /** 方法说明：注入实例、任务、激活意图 Mapper 及可选本地待办索引，初始化后台异步刷新缓存。 */
    @Autowired
    public OverviewController(WorkflowInstanceMapper instanceMapper,
                              TaskInstanceMapper taskMapper,
                              @Autowired(required = false) ActivationIntentMapper activationIntentMapper,
                              @Autowired(required = false) PendingTaskFeed pendingTaskFeed) {
        this.instanceMapper = instanceMapper;
        this.taskMapper = taskMapper;
        this.activationIntentMapper = activationIntentMapper;
        this.pendingTaskFeed = pendingTaskFeed;
        this.refreshExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "overview-stats-refresh");
            thread.setDaemon(true);
            return thread;
        });
        AtomicInteger seq = new AtomicInteger(1);
        this.queryExecutor = Executors.newFixedThreadPool(2, runnable -> {
            Thread thread = new Thread(runnable, "overview-stats-query-" + seq.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        });
        this.statsCache = Caffeine.newBuilder()
                .maximumSize(1000)
                .refreshAfterWrite(REFRESH_AFTER_WRITE)
                .expireAfterWrite(EXPIRE_AFTER_WRITE)
                .executor(refreshExecutor)
                .build(this::loadStatsForTenant);
    }

    /** 方法说明：应用启动就绪后后台异步预热默认租户统计缓存，避免首次打开总览页等待大表索引扫描。 */
    @EventListener(ApplicationReadyEvent.class)
    public void warmUpOnStartup() {
        refreshExecutor.execute(() -> {
            try {
                statsCache.get(TenantContext.LEGACY_TENANT);
            } catch (Exception error) {
                log.debug("总览统计启动预热失败（不影响后续按需加载）: {}", error.getMessage());
            }
        });
    }

    /** 方法说明：汇总当前租户的流程实例、任务、异常与异步续跑意图精确统计。 */
    @GetMapping("/stats")
    public ApiResponse<OverviewStats> stats() {
        String tenantId = TenantContext.currentOrLegacy();
        int livePendingFeedSize = pendingTaskFeed == null ? 0 : pendingTaskFeed.size();
        OverviewStats cached = statsCache.get(tenantId);
        return ApiResponse.ok(cached.withPendingFeedSize(livePendingFeedSize));
    }

    /** 方法说明：按指定租户并行执行覆盖索引聚合查询，加载全量精确统计。 */
    private OverviewStats loadStatsForTenant(String tenantId) {
        CompletableFuture<List<TaskInstanceMapper.StatusCountRow>> taskCountFuture =
                CompletableFuture.supplyAsync(() -> {
                    try (TenantContext.Scope ignored = TenantContext.open(tenantId)) {
                        return taskMapper.countByStatus();
                    }
                }, queryExecutor);

        List<WorkflowInstanceMapper.StatusCountRow> instanceRows;
        long instanceAbnormal;
        long failedActivationIntents;
        try (TenantContext.Scope ignored = TenantContext.open(tenantId)) {
            instanceRows = instanceMapper.countByStatus();
            instanceAbnormal = instanceMapper.countAbnormalInstances();
            failedActivationIntents = activationIntentMapper == null ? 0L : activationIntentMapper.countByStatus(4);
        }

        List<TaskInstanceMapper.StatusCountRow> taskRows = taskCountFuture.join();

        long instanceRunning = 0L;
        long instanceCompleted = 0L;
        long instanceTerminated = 0L;
        long instanceCanceled = 0L;
        long instanceRejected = 0L;
        if (instanceRows != null) {
            for (WorkflowInstanceMapper.StatusCountRow row : instanceRows) {
                if (row == null || row.status() == null) {
                    continue;
                }
                switch (row.status()) {
                    case InstanceStatusCodec.RUNNING -> instanceRunning += row.count();
                    case InstanceStatusCodec.COMPLETED -> instanceCompleted += row.count();
                    case InstanceStatusCodec.TERMINATED -> instanceTerminated += row.count();
                    case InstanceStatusCodec.CANCELED -> instanceCanceled += row.count();
                    case InstanceStatusCodec.REJECTED -> instanceRejected += row.count();
                    default -> {
                    }
                }
            }
        }
        long instanceTotal = instanceRunning + instanceCompleted + instanceTerminated
                + instanceCanceled + instanceRejected;

        long taskPending = 0L;
        long taskApproved = 0L;
        long taskRejected = 0L;
        long taskTransferred = 0L;
        long taskVoided = 0L;
        long taskTimeoutHandled = 0L;
        if (taskRows != null) {
            for (TaskInstanceMapper.StatusCountRow row : taskRows) {
                if (row == null || row.status() == null) {
                    continue;
                }
                int code = row.status();
                if (code == TaskStatus.PENDING.code) {
                    taskPending += row.count();
                } else if (code == TaskStatus.APPROVED.code) {
                    taskApproved += row.count();
                } else if (code == TaskStatus.REJECTED.code) {
                    taskRejected += row.count();
                } else if (code == TaskStatus.TRANSFERRED.code) {
                    taskTransferred += row.count();
                } else if (code == TaskStatus.VOIDED.code) {
                    taskVoided += row.count();
                } else if (code == TaskStatus.TIMEOUT_HANDLED.code) {
                    taskTimeoutHandled += row.count();
                }
            }
        }
        long taskCompleted = taskApproved + taskRejected + taskTransferred + taskTimeoutHandled;
        long taskTotal = taskCompleted + taskPending + taskVoided;
        int pendingFeedSize = pendingTaskFeed == null ? 0 : pendingTaskFeed.size();

        return new OverviewStats(
                instanceRunning,
                instanceCompleted,
                instanceTerminated,
                instanceCanceled,
                instanceRejected,
                instanceAbnormal,
                instanceTotal,
                taskPending,
                taskApproved,
                taskRejected,
                taskTransferred,
                taskVoided,
                taskTimeoutHandled,
                taskCompleted,
                taskTotal,
                failedActivationIntents,
                pendingFeedSize);
    }

    /** 方法说明：容器关闭时释放总览统计后台刷新与并行查询线程池。 */
    @PreDestroy
    @Override
    public void close() {
        refreshExecutor.shutdown();
        queryExecutor.shutdown();
    }

    /** 总览统计响应体：全量精确计数，区分在途/完成/异常实例与待办/已完成任务。 */
    public record OverviewStats(
            long instanceRunning,
            long instanceCompleted,
            long instanceTerminated,
            long instanceCanceled,
            long instanceRejected,
            long instanceAbnormal,
            long instanceTotal,
            long taskPending,
            long taskApproved,
            long taskRejected,
            long taskTransferred,
            long taskVoided,
            long taskTimeoutHandled,
            long taskCompleted,
            long taskTotal,
            long failedActivationIntents,
            int pendingFeedSize) {

        /** 方法说明：刷新实时内存待办索引大小，复用其余缓存统计字段。 */
        OverviewStats withPendingFeedSize(int livePendingFeedSize) {
            if (this.pendingFeedSize == livePendingFeedSize) {
                return this;
            }
            return new OverviewStats(
                    instanceRunning, instanceCompleted, instanceTerminated, instanceCanceled,
                    instanceRejected, instanceAbnormal, instanceTotal, taskPending, taskApproved,
                    taskRejected, taskTransferred, taskVoided, taskTimeoutHandled, taskCompleted,
                    taskTotal, failedActivationIntents, livePendingFeedSize);
        }
    }
}
