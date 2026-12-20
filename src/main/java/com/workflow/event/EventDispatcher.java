/** 模块说明：实现事件 Outbox 的批量领取与批量回调派发。 */
package com.workflow.event;

import com.workflow.persistence.entity.EventOutboxEntity;
import com.workflow.persistence.mapper.EventOutboxMapper;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import com.workflow.runtime.ownership.ShardOwnership;


/**
 * 可靠事件出口的批量派发器。
 *
 * 设计说明：
 * - 领取：CAS 两段式（无锁快照读 SELECT + status=0→PROCESSING(3) 条件 UPDATE 抢占，带 claimed_at 租约），
 *   多节点互斥不重复领取。
 * - 派发：按批提交到有界派发线程池，监听器收到整批事件做批量回调（批量通知/批量写入）。
 * - 成功：批量标记 SENT(1)；失败：批量标记 FAILED(2)，不阻塞后续批次。
 * - 租约回收：领取后节点崩溃的事件由周期扫描把超时 PROCESSING 重置回 PENDING 重投
 *   （at-least-once，监听器需幂等消费）——修复"领取后崩溃永久卡 SENT"的缺陷。
 * - 领取与派发分离：Outbox 消费不阻塞 Workflow Kernel 的任何路径。
 */
public class EventDispatcher implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(EventDispatcher.class);
    /** 租约回收扫描节流间隔：避免每轮轮询（默认 100ms）都执行回收 UPDATE。 */
    private static final long RECLAIM_INTERVAL_MS = 30_000L;
    /** 单轮回收行数上限：缩小 UPDATE 锁范围，降低多实例并发回收/领取的交叉锁概率。 */
    private static final int RECLAIM_BATCH_LIMIT = 200;
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {
    };
    private final EventOutboxMapper mapper;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final int batchLimit;
    private final long pollIntervalMs;
    /** 领取租约秒数：超过该时长仍处于 PROCESSING 的领取视为节点崩溃残留，回收重投。 */
    private final long claimLeaseSeconds;
    private final List<EventListener> listeners = new CopyOnWriteArrayList<>();
    private final ScheduledExecutorService pollExecutor;
    private final ExecutorService dispatchExecutor;
    private volatile boolean running = true;
    /** 上次回收扫描时间（毫秒），用于 30 秒节流。 */
    private volatile long lastReclaimAt = 0L;
    /** 分片归属（多节点部署注入）：只领取本节点归属实例的事件，未注入时不过滤（单节点零开销）。 */
    private volatile ShardOwnership shardOwnership;

    /** 方法说明：注入分片归属计算器。
     * 为什么必须过滤：非 owner 节点消费事件后提交的恢复命令会被分片路由拒绝（WF-3102），
     * 监听器吞掉异常、事件仍被标记 SENT → 恢复永久丢失（父流程卡死）；
     * 同时避免非归属实例的变更污染本节点 NodeState 容器。 */
    public void setShardOwnership(ShardOwnership ownership) {
        this.shardOwnership = ownership;
    }

    /** 方法说明：初始化事件批量派发器（领取线程 + 派发线程池）；租约默认 60 秒。 */
    public EventDispatcher(EventOutboxMapper mapper, TransactionTemplate transactionTemplate,
                           ObjectMapper objectMapper, int batchLimit, long pollIntervalMs, int dispatchThreads) {
        this(mapper, transactionTemplate, objectMapper, batchLimit, pollIntervalMs, dispatchThreads, 60L);
    }

    /** 方法说明：初始化事件批量派发器，并指定领取租约秒数（生产按监听器批量耗时配置）。 */
    public EventDispatcher(EventOutboxMapper mapper, TransactionTemplate transactionTemplate,
                           ObjectMapper objectMapper, int batchLimit, long pollIntervalMs, int dispatchThreads,
                           long claimLeaseSeconds) {
        if (mapper == null) {
            throw new IllegalArgumentException("mapper is required");
        }
        if (batchLimit <= 0 || pollIntervalMs <= 0 || dispatchThreads <= 0 || claimLeaseSeconds <= 0) {
            throw new IllegalArgumentException(
                    "batchLimit, pollIntervalMs, dispatchThreads and claimLeaseSeconds must be positive");
        }
        this.mapper = mapper;
        this.transactionTemplate = transactionTemplate;
        this.objectMapper = objectMapper == null ? tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build() : objectMapper;
        this.batchLimit = batchLimit;
        this.pollIntervalMs = pollIntervalMs;
        this.claimLeaseSeconds = claimLeaseSeconds;
        AtomicInteger sequence = new AtomicInteger();
        ThreadFactory pollFactory = task -> {
            Thread thread = new Thread(task, "event-dispatch-poll");
            thread.setDaemon(true);
            return thread;
        };
        ThreadFactory dispatchFactory = task -> {
            Thread thread = new Thread(task, "event-dispatch-worker-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        // 单线程定时领取事件，固定线程池异步派发；均使用守护线程避免阻塞 JVM 退出
        this.pollExecutor = Executors.newSingleThreadScheduledExecutor(pollFactory);
        this.dispatchExecutor = Executors.newFixedThreadPool(dispatchThreads, dispatchFactory);
    }

    /** 方法说明：注册批量事件监听器，可注册多个，全部按批收到同一批事件。 */
    public void addListener(EventListener listener) {
        if (listener == null) {
            throw new IllegalArgumentException("listener is required");
        }
        listeners.add(listener);
    }

    /** 方法说明：启动后台领取循环。
     * 外层 pollSafely 兜住任何未捕获异常/错误——scheduleAtFixedRate 的任务一旦抛出
     * 就会永久取消（历史缺陷：一次逃逸异常导致事件派发停摆 5 小时、Outbox 积压 20 万）。 */
    public void start() {
        pollExecutor.scheduleAtFixedRate(this::pollSafely, 0, pollIntervalMs, TimeUnit.MILLISECONDS);
    }

    /** 方法说明：轮询安全外壳：任何 Throwable 都只记录日志，周期任务绝不终止。 */
    private void pollSafely() {
        try {
            pollOnce();
        } catch (Throwable error) {
            log.error("事件派发轮询发生未捕获异常（周期任务继续运行）", error);
        }
    }

    /** 方法说明：领取一批待派发事件并异步批量回调监听器。
     * 领取采用 CAS 两段式（READ COMMITTED 下标准做法）：
     * 1) 普通快照读 SELECT（无 FOR UPDATE，走 idx_event_claim，无锁）；
     * 2) UPDATE ... WHERE id IN (...) AND status=0 条件抢占（返回影响行数）。
     * 多节点竞争时：抢占成功的行 status 置 1，失败方 affected=0 放弃该行；
     * 部分竞争时按 status=1 确认实际抢到的批次，保证同一事件只被一个节点派发。
     * 相比 FOR UPDATE SKIP LOCKED（每行先加锁再跳过，锁交互开销大），本方案 SELECT 阶段无锁，
     * 锁仅存在于 UPDATE 触及的行，性能与并发友好。 */
    public void pollOnce() {
        if (!running) {
            return;
        }
        // 先回收超时未完成的领取（节点崩溃残留）——30 秒节流，不拖慢正常轮询
        reclaimStaleClaimsIfDue();
        List<EventOutboxEntity> batch;
        try {
            if (transactionTemplate == null) {
                // 内嵌/测试直连路径：无事务模板时直接领取并标记，语义与事务路径一致。
                batch = claimCandidates();
            } else {
                batch = transactionTemplate.execute(status -> claimCandidates());
            }
        } catch (RuntimeException error) {
            log.warn("事件 Outbox 领取失败，等待下一轮 errorType={} message={}",
                    error.getClass().getSimpleName(), error.getMessage());
            return;
        }
        if (batch == null || batch.isEmpty()) {
            return;
        }
        List<DispatchedEvent> events = new ArrayList<>(batch.size());
        for (EventOutboxEntity entity : batch) {
            events.add(toDispatchedEvent(entity));
        }
        log.debug("事件 Outbox 领取并派发 count={}", events.size());
        try {
            dispatchExecutor.execute(() -> dispatch(events));
        } catch (RuntimeException error) {
            markFailed(events);
        }
    }

    /** 方法说明：SELECT（无锁）→ 条件 UPDATE 抢占 → 部分竞争时按 status=1 确认实际抢到的批次。 */
    private List<EventOutboxEntity> claimCandidates() {
        List<EventOutboxEntity> pending = mapper.selectPending(batchLimit, LocalDateTime.now());
        if (pending.isEmpty()) {
            return List.of();
        }
        // 多节点：只竞争本节点归属实例的事件；instanceId 缺失的行无法判定归属，跳过等待恢复扫描
        ShardOwnership ownership = this.shardOwnership;
        if (ownership != null) {
            pending = pending.stream()
                    .filter(event -> event.getInstanceId() != null
                            && ownership.isLocalOwner(event.getInstanceId()))
                    .toList();
            if (pending.isEmpty()) {
                return List.of();
            }
        }
        List<Long> ids = pending.stream().map(EventOutboxEntity::getId).toList();
        int claimed = mapper.claimBatch(ids);
        if (claimed == ids.size()) {
            return pending;
        }
        if (claimed == 0) {
            return List.of();
        }
        // 部分竞争：只派发本轮实际抢占成功的行（UPDATE 影响行 = status 0→1 的行）
        return mapper.selectClaimedByIds(ids);
    }

    /** 方法说明：批量回调全部监听器；成功标记 SENT；任一监听器失败则整批标记 FAILED。 */
    private void dispatch(List<DispatchedEvent> events) {
        if (listeners.isEmpty()) {
            // 无监听器视为投递完成（与旧语义一致）：推进为 SENT，避免被租约回收反复重投
            markSent(events);
            return;
        }
        try {
            for (EventListener listener : listeners) {
                listener.onEvents(events);
            }
            markSent(events);
        } catch (RuntimeException error) {
            log.error("事件批量回调失败，整批标记 FAILED count={} errorType={} message={}",
                    events.size(), error.getClass().getSimpleName(), error.getMessage());
            markFailed(events);
        }
    }

    /** 方法说明：将整批事件标记为已派发（SENT），一条 SQL 批量更新。 */
    private void markSent(List<DispatchedEvent> events) {
        try {
            List<Long> ids = events.stream().map(DispatchedEvent::id).toList();
            if (transactionTemplate == null) {
                mapper.markSentBatch(ids);
            } else {
                transactionTemplate.executeWithoutResult(status -> mapper.markSentBatch(ids));
            }
        } catch (RuntimeException error) {
            // 标记失败时事件停在 PROCESSING，由租约回收重置回 PENDING 重投（at-least-once）
            log.warn("事件批量标记 SENT 失败，等待租约回收重投 errorType={} message={}",
                    error.getClass().getSimpleName(), error.getMessage());
        }
    }

    /** 方法说明：将整批事件标记为 FAILED，一条 SQL 批量更新。 */
    private void markFailed(List<DispatchedEvent> events) {
        try {
            List<Long> ids = events.stream().map(DispatchedEvent::id).toList();
            if (transactionTemplate == null) {
                mapper.markFailedBatch(ids);
            } else {
                transactionTemplate.executeWithoutResult(status -> mapper.markFailedBatch(ids));
            }
        } catch (RuntimeException error) {
            log.warn("事件批量标记 FAILED 失败 errorType={} message={}",
                    error.getClass().getSimpleName(), error.getMessage());
        }
    }

    /** 方法说明：把 Outbox 实体转换为监听器可消费的不可变事件视图。 */
    private DispatchedEvent toDispatchedEvent(EventOutboxEntity entity) {
        List<Long> subjectIds = parseArray(entity.getSubjectIdsJson());
        Map<String, Object> payload = parseObject(entity.getPayloadJson());
        return new DispatchedEvent(entity.getId(), entity.getInstanceId(), entity.getNodeId(),
                entity.getEventType(), subjectIds, payload, entity.getTriggerLsn());
    }

    /** 方法说明：解析订阅主体 ID 列表 JSON，空值或解析失败时返回空列表。 */
    private List<Long> parseArray(String json) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        try {
            return objectMapper.readValue(json, new TypeReference<List<Long>>() {
            });
        } catch (Exception error) {
            log.warn("事件 subject_ids 解析失败，按空数组处理 id={} error={}", json, error.getMessage());
            return List.of();
        }
    }

    /** 方法说明：解析事件负载 JSON，空值或解析失败时返回空映射。 */
    private Map<String, Object> parseObject(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        try {
            return objectMapper.readValue(json, MAP_TYPE);
        } catch (Exception error) {
            log.warn("事件 payload 解析失败，按空对象处理 error={}", error.getMessage());
            return Map.of();
        }
    }

    /**
     * 方法说明：周期回收超时未完成的领取（节点在"领取后、派发完成前"崩溃的残留），
     * 把 PROCESSING 且领取时间早于租约阈值的事件重置为 PENDING 重新投递。
     *
     * <p>为什么需要：领取与派发分离（异步线程池）后，进程崩溃会在 DB 留下 PROCESSING 行；
     * 没有回收则这些事件永久丢失。重复投递风险由 at-least-once 语义接受（监听器幂等）。</p>
     */
    private void reclaimStaleClaimsIfDue() {
        long now = System.currentTimeMillis();
        if (now - lastReclaimAt < RECLAIM_INTERVAL_MS) {
            return;
        }
        lastReclaimAt = now;
        try {
            LocalDateTime staleBefore = LocalDateTime.now().minusSeconds(claimLeaseSeconds);
            Integer reclaimed = transactionTemplate == null
                    ? mapper.reclaimStaleClaims(staleBefore, RECLAIM_BATCH_LIMIT)
                    : transactionTemplate.execute(status -> mapper.reclaimStaleClaims(staleBefore, RECLAIM_BATCH_LIMIT));
            if (reclaimed != null && reclaimed > 0) {
                log.warn("事件 Outbox 回收超时未完成领取，重置为 PENDING 重投 reclaimed={} leaseSeconds={}",
                        reclaimed, claimLeaseSeconds);
            }
        } catch (RuntimeException error) {
            // 回收失败不影响正常派发；下一轮（30 秒后）重试
            log.warn("事件 Outbox 领取回收失败，等待下一轮 error={}", error.getMessage());
        }
    }

    @Override
    /** 方法说明：停止领取与派发线程；未完成批次留在 PROCESSING，
     * 由重启后的租约回收扫描重置重投（不再依赖人工重驱）。 */
    public void close() {
        running = false;
        pollExecutor.shutdownNow();
        dispatchExecutor.shutdownNow();
        try {
            pollExecutor.awaitTermination(1, TimeUnit.SECONDS);
            dispatchExecutor.awaitTermination(1, TimeUnit.SECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }
}