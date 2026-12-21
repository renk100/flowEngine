/** 模块说明：管理动作级撤回台账的 L1 缓存与强一致叠加查询（DB + PendingChangeStore + Caffeine）。 */
package com.workflow.runtime.recall;

import tools.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.workflow.changeset.ActionRecallRecord;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.persistence.entity.ActionRecallRecordEntity;
import com.workflow.persistence.mapper.ActionRecallRecordMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 动作级撤回台账存储与缓存视图。
 *
 * <p>设计原则：</p>
 * <ul>
 *   <li>正常业务提交路径仅写本地 Caffeine 有界缓存，零额外 DB 查询；持久化解耦到 ChangeSet 异步批量落库；</li>
 *   <li>撤回路径仅对单任务/单实例触发，先查 L1 缓存与 {@link PendingChangeStore}，未命中再回源
 *       {@link ActionRecallRecordMapper} 并叠加未刷盘变更，保障高频连续“审批后立刻撤回”的一致性。</li>
 * </ul>
 */
public class RecallRecordStore implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(RecallRecordStore.class);

    private final PendingChangeStore pendingChangeStore;
    private final ActionRecallRecordMapper mapper;
    private final ObjectMapper objectMapper;
    private volatile ScheduledExecutorService retentionScheduler;

    /** 按 taskId 索引仍可撤回的动作记录列表（通常 1 条，含历史多次重审时按 id 升序）。 */
    private final Cache<Long, List<ActionRecallRecord>> activeByTask = Caffeine.newBuilder()
            .maximumSize(100_000)
            .expireAfterWrite(Duration.ofHours(6))
            .build();

    /** 按 instanceId 索引仍可撤回的动作记录列表。 */
    private final Cache<Long, List<ActionRecallRecord>> activeByInstance = Caffeine.newBuilder()
            .maximumSize(100_000)
            .expireAfterWrite(Duration.ofHours(6))
            .build();

    /** 最近一次操作台账（含 RECALLED），用于快速给出明确错误提示（“已撤回” vs “无记录”）。 */
    private final Cache<Long, ActionRecallRecord> latestByTask = Caffeine.newBuilder()
            .maximumSize(100_000)
            .expireAfterWrite(Duration.ofHours(6))
            .build();

    /** 已在内存完成撤回、可能尚未刷盘的记录 ID，用于立刻屏蔽尚未落库的 DB 激活行。 */
    private final Cache<Long, Boolean> recalledIds = Caffeine.newBuilder()
            .maximumSize(200_000)
            .expireAfterWrite(Duration.ofHours(6))
            .build();

    /** 每个实例最近一次已撤回动作的 WAL LSN（缓存未命中时回源 action_recall_record，支撑跨重启陈旧完成事件抑制）。 */
    private final Cache<Long, Long> maxRecalledLsnByInstance = Caffeine.newBuilder()
            .maximumSize(100_000)
            .expireAfterWrite(Duration.ofHours(6))
            .build();

    /** 方法说明：构造纯内存测试用台账存储（无 DB Mapper）。 */
    public RecallRecordStore(PendingChangeStore pendingChangeStore) {
        this(pendingChangeStore, null, null);
    }

    /** 方法说明：构造完整撤回台账存储（L1 Caffeine + PendingChangeStore + MyBatis Mapper）。 */
    public RecallRecordStore(PendingChangeStore pendingChangeStore,
                             ActionRecallRecordMapper mapper,
                             ObjectMapper objectMapper) {
        this.pendingChangeStore = pendingChangeStore;
        this.mapper = mapper;
        this.objectMapper = objectMapper == null
                ? tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build()
                : objectMapper;
    }

    /** 方法说明：WAL 确认后将新产生的动作撤回台账发布到内存索引（热路径调用，无 DB I/O）。 */
    public void recordCommitted(ActionRecallRecord record) {
        if (record == null) {
            return;
        }
        if ("RECALLED".equalsIgnoreCase(record.status())) {
            recalledIds.put(record.id(), Boolean.TRUE);
            latestByTask.put(record.taskId(), record);
            if (record.actionLsn() > 0) {
                maxRecalledLsnByInstance.asMap().merge(record.instanceId(), record.actionLsn(), Math::max);
            }
            return;
        }
        activeByTask.asMap().compute(record.taskId(), (key, existing) -> appendDistinctSorted(existing, record));
        activeByInstance.asMap().compute(record.instanceId(), (key, existing) -> appendDistinctSorted(existing, record));
        latestByTask.put(record.taskId(), record);
    }

    /** 方法说明：WAL 确认撤回成功后立即在内存摘除已撤回源动作 ID，消除刷盘窗口内重复撤回窗口。 */
    public void markRecalledInMemory(Collection<Long> ids) {
        if (ids == null || ids.isEmpty()) {
            return;
        }
        Set<Long> idSet = ids instanceof Set<Long> s ? s : new HashSet<>(ids);
        for (Long id : idSet) {
            if (id != null) {
                recalledIds.put(id, Boolean.TRUE);
            }
        }
        activeByTask.asMap().forEach((taskId, list) -> {
            boolean matched = false;
            for (ActionRecallRecord item : list) {
                if (idSet.contains(item.id())) {
                    matched = true;
                    if (item.actionLsn() > 0) {
                        maxRecalledLsnByInstance.asMap().merge(item.instanceId(), item.actionLsn(), Math::max);
                    }
                }
            }
            if (matched) {
                activeByTask.asMap().computeIfPresent(taskId, (k, existing) -> removeByIds(existing, idSet));
                latestByTask.asMap().computeIfPresent(taskId, (k, latest) ->
                        idSet.contains(latest.id()) ? latest.withStatus("RECALLED") : latest);
            }
        });
        activeByInstance.asMap().forEach((instanceId, list) -> {
            boolean matched = false;
            for (ActionRecallRecord item : list) {
                if (idSet.contains(item.id())) {
                    matched = true;
                    if (item.actionLsn() > 0) {
                        maxRecalledLsnByInstance.asMap().merge(instanceId, item.actionLsn(), Math::max);
                    }
                }
            }
            if (matched) {
                activeByInstance.asMap().computeIfPresent(instanceId, (k, existing) -> removeByIds(existing, idSet));
            }
        });
    }

    /**
     * 方法说明：WAL/补偿事务提交成功后，在内存中将刚被标记为 RECALLED 的台账恢复为 ACTIVE（纯内存发布，DB 变更随 ChangeSet 同事务落库）。
     */
    public void restoreRecalledInMemory(ActionRecallRecord record) {
        if (record == null) {
            return;
        }
        ActionRecallRecord activeRecord = record.withStatus("ACTIVE");
        recalledIds.invalidate(record.id());
        maxRecalledLsnByInstance.invalidate(record.instanceId());
        activeByTask.asMap().compute(activeRecord.taskId(),
                (key, existing) -> appendDistinctSorted(existing, activeRecord));
        activeByInstance.asMap().compute(activeRecord.instanceId(),
                (key, existing) -> appendDistinctSorted(existing, activeRecord));
        latestByTask.put(activeRecord.taskId(), activeRecord);
    }

    /**
     * 方法说明：记录某实例在恢复/撤回屏障之前已失效的 WAL LSN 上界（供重启后快速抑制陈旧子流程完成回调）。
     */
    public void recordRecalledBarrierLsn(long instanceId, long barrierLsn) {
        if (barrierLsn > 0) {
            maxRecalledLsnByInstance.asMap().merge(instanceId, barrierLsn, Math::max);
        }
    }

    /**
     * 方法说明：判断子流程完成事件对应的 triggerLsn 是否已被撤回
     * （综合内存缓存 + PendingChangeStore 未刷盘变更 + 跨重启 DB 回源）。
     */
    public boolean isCompletionLsnRecalled(long instanceId, Long triggerLsn) {
        if (triggerLsn == null || triggerLsn <= 0) {
            return false;
        }
        Long cachedMax = maxRecalledLsnByInstance.getIfPresent(instanceId);
        if (cachedMax != null && triggerLsn <= cachedMax) {
            return true;
        }
        if (pendingChangeStore != null && isTriggerSuppressedByPendingChanges(instanceId, triggerLsn)) {
            return true;
        }
        if (mapper != null) {
            Long dbMax = mapper.selectMaxRecalledActionLsnByInstanceId(instanceId);
            if (dbMax != null && dbMax > 0) {
                maxRecalledLsnByInstance.asMap().merge(instanceId, dbMax, Math::max);
                return triggerLsn <= dbMax;
            }
        }
        return false;
    }

    /** 方法说明：遍历未刷盘变更，判断给定触发 LSN 是否早于实例复活屏障或已被撤回/重激活记录覆盖。 */
    private boolean isTriggerSuppressedByPendingChanges(long instanceId, long triggerLsn) {
        List<ChangeSet> pendingList = pendingChangeStore.getAll(instanceId);
        if (pendingList.isEmpty()) {
            return false;
        }
        // 按 ChangeSet 正序扫描：维护记录动作 LSN、当前撤回态与实例复活屏障
        Map<Long, Long> knownActionLsnById = new HashMap<>();
        Map<Long, Long> pendingRecalledAtLsn = new HashMap<>();
        long pendingReviveLsn = 0L;
        for (ChangeSet pending : pendingList) {
            long csLsn = pending.getLsn() == null ? 0L : pending.getLsn();
            for (ActionRecallRecord rec : pending.getActionRecallRecords()) {
                long actionLsn = rec.actionLsn() > 0 ? rec.actionLsn() : csLsn;
                if (actionLsn > 0) {
                    knownActionLsnById.put(rec.id(), actionLsn);
                }
                if ("RECALLED".equalsIgnoreCase(rec.status())) {
                    pendingRecalledAtLsn.put(rec.id(), csLsn);
                } else if ("ACTIVE".equalsIgnoreCase(rec.status())) {
                    pendingRecalledAtLsn.remove(rec.id());
                }
            }
            for (Long recalledId : pending.getRecalledRecordIds()) {
                pendingRecalledAtLsn.put(recalledId, csLsn);
            }
            for (Long reactivatedId : pending.getReactivatedRecordIds()) {
                pendingRecalledAtLsn.remove(reactivatedId);
            }
            InstanceStatusChange statusChange = pending.getInstanceStatusChange();
            if (statusChange != null) {
                if ("RUNNING".equalsIgnoreCase(statusChange.newStatus())
                        && isTerminalInstanceStatus(statusChange.oldStatus())) {
                    pendingReviveLsn = Math.max(pendingReviveLsn, csLsn);
                } else if (isTerminalInstanceStatus(statusChange.newStatus())
                        && !pending.getReactivatedRecordIds().isEmpty()) {
                    // 仅补偿还原场景将实例恢复为终态时清除撤回复活屏障；普通重审终态仍需保留以屏蔽更早周期事件
                    pendingReviveLsn = 0L;
                }
            }
        }
        // 早于实例终态复活屏障的旧完成回调一律抑制
        if (pendingReviveLsn > 0 && triggerLsn < pendingReviveLsn) {
            return true;
        }
        // 记录曾被撤回且尚未重激活时，不晚于动作 LSN 或早于撤回 LSN 的触发事件均视为陈旧回调
        for (Map.Entry<Long, Long> entry : pendingRecalledAtLsn.entrySet()) {
            long actionLsn = knownActionLsnById.getOrDefault(entry.getKey(), 0L);
            if (actionLsn > 0 && triggerLsn <= actionLsn) {
                return true;
            }
            long recallCsLsn = entry.getValue();
            if (recallCsLsn > 0 && triggerLsn < recallCsLsn) {
                return true;
            }
        }
        return false;
    }

    /** 方法说明：判断实例状态字符串是否代表终态。 */
    private static boolean isTerminalInstanceStatus(String status) {
        return "COMPLETED".equalsIgnoreCase(status)
                || "REJECTED".equalsIgnoreCase(status)
                || "CANCELED".equalsIgnoreCase(status)
                || "TERMINATED".equalsIgnoreCase(status)
                || "FAILED".equalsIgnoreCase(status);
    }

    /**
     * 方法说明：按保留期分批清理已过期动作撤回台账（默认单轮时间预算 15s），兼容旧 4 参调用。
     */
    public int purgeExpiredRecords(Duration recalledRetention,
                                   Duration activeRetention,
                                   int batchSize,
                                   int maxBatches) {
        return purgeExpiredRecords(recalledRetention, activeRetention, batchSize, maxBatches, Duration.ofSeconds(15));
    }

    /**
     * 方法说明：按索引分批清理过期动作撤回台账，并保护仍处于 RUNNING 态的长周期流程。
     * <p>两阶段执行：先清 RECALLED 过期行（走 idx_recall_status_created），再清已终态实例的超期 ACTIVE 行；
     * 任一阶段受 {@code maxBatches} 与 {@code timeBudget} 双重有界保护，防止长期占用数据库连接或阻塞业务。</p>
     *
     * @param recalledRetention 已撤回（RECALLED）记录保留时长（例如 7 天）
     * @param activeRetention   已终态历史记录最大保留时长（例如 30 天）
     * @param batchSize         单批 DELETE 行数上限（避免大事务锁表）
     * @param maxBatches        单次调度总批次数上限
     * @param timeBudget        单次调度最大执行时间预算
     * @return 本轮累计清理行数
     */
    public int purgeExpiredRecords(Duration recalledRetention,
                                   Duration activeRetention,
                                   int batchSize,
                                   int maxBatches,
                                   Duration timeBudget) {
        if (mapper == null || batchSize <= 0 || maxBatches <= 0) {
            return 0;
        }
        // 保留期/时间预算缺省值兜底，并计算本轮截止时间
        Duration effectiveRecalled = (recalledRetention == null || recalledRetention.isNegative())
                ? Duration.ofDays(7) : recalledRetention;
        Duration effectiveActive = (activeRetention == null || activeRetention.isNegative())
                ? Duration.ofDays(30) : activeRetention;
        long budgetNanos = (timeBudget == null || timeBudget.isZero() || timeBudget.isNegative())
                ? Duration.ofSeconds(15).toNanos()
                : timeBudget.toNanos();
        long startedNanos = System.nanoTime();
        long deadlineNanos = startedNanos + budgetNanos;

        LocalDateTime now = LocalDateTime.now();
        LocalDateTime recalledCutoff = now.minus(effectiveRecalled);
        LocalDateTime activeCutoff = now.minus(effectiveActive);

        int batchesUsed = 0;
        int recalledDeleted = 0;
        // 第一阶段：按状态索引分批清理过期的 RECALLED 记录
        while (batchesUsed < maxBatches && System.nanoTime() < deadlineNanos) {
            int deleted = mapper.deleteExpiredRecalledBatch(recalledCutoff, batchSize);
            batchesUsed++;
            recalledDeleted += deleted;
            if (deleted < batchSize) {
                break;
            }
        }

        int terminalActiveDeleted = 0;
        // 第二阶段：仅清理已终态实例的超期 ACTIVE 记录，保护运行中长流程
        while (batchesUsed < maxBatches && System.nanoTime() < deadlineNanos) {
            int deleted = mapper.deleteExpiredTerminalActiveBatch(activeCutoff, batchSize);
            batchesUsed++;
            terminalActiveDeleted += deleted;
            if (deleted < batchSize) {
                break;
            }
        }

        int totalDeleted = recalledDeleted + terminalActiveDeleted;
        if (totalDeleted > 0) {
            long elapsedMs = (System.nanoTime() - startedNanos) / 1_000_000L;
            log.info("定期清理过期动作撤回台账完成 totalDeleted={} recalledDeleted={} terminalActiveDeleted={} "
                            + "batchesUsed={} elapsedMs={} recalledBefore={} activeBefore={}",
                    totalDeleted, recalledDeleted, terminalActiveDeleted,
                    batchesUsed, elapsedMs, recalledCutoff, activeCutoff);
        }
        return totalDeleted;
    }

    /**
     * 方法说明：启动后台周期性保留期清理线程（默认单轮预算 15s），防止 action_recall_record 表无界膨胀。
     */
    public synchronized void startRetentionCleaner(Duration recalledRetention,
                                                   Duration activeRetention,
                                                   int batchSize,
                                                   int maxBatches,
                                                   Duration interval) {
        startRetentionCleaner(recalledRetention, activeRetention, batchSize, maxBatches, interval, Duration.ofSeconds(15));
    }

    /**
     * 方法说明：启动后台周期性保留期清理线程，按批量上限与时间预算限流执行过期清理。
     */
    public synchronized void startRetentionCleaner(Duration recalledRetention,
                                                   Duration activeRetention,
                                                   int batchSize,
                                                   int maxBatches,
                                                   Duration interval,
                                                   Duration timeBudget) {
        if (mapper == null || retentionScheduler != null) {
            return;
        }
        long periodMillis = (interval == null || interval.isZero() || interval.isNegative())
                ? Duration.ofMinutes(5).toMillis()
                : Math.max(1_000L, interval.toMillis());
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "recall-record-retention-cleaner");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                purgeExpiredRecords(recalledRetention, activeRetention, batchSize, maxBatches, timeBudget);
            } catch (RuntimeException error) {
                log.warn("定期清理过期动作撤回台账失败，等待下一周期重试", error);
            }
        }, periodMillis, periodMillis, TimeUnit.MILLISECONDS);
        this.retentionScheduler = scheduler;
    }

    /** 方法说明：关闭后台保留期清理调度器并释放线程资源。 */
    @Override
    public synchronized void close() {
        ScheduledExecutorService scheduler = this.retentionScheduler;
        if (scheduler != null) {
            this.retentionScheduler = null;
            scheduler.shutdownNow();
        }
    }

    /** 方法说明：按任务 ID 查询最新一条仍可撤回（ACTIVE）的动作台账；合并内存、未刷盘与 DB。 */
    public Optional<ActionRecallRecord> findLatestActiveByTaskId(long taskId) {
        List<ActionRecallRecord> cached = activeByTask.getIfPresent(taskId);
        if (cached != null) {
            for (int i = cached.size() - 1; i >= 0; i--) {
                ActionRecallRecord candidate = cached.get(i);
                if (!isRecalled(candidate.instanceId(), candidate.id())) {
                    return Optional.of(candidate);
                }
            }
        }
        if (mapper != null) {
            ActionRecallRecordEntity entity = mapper.selectLatestActiveByTaskId(taskId);
            if (entity != null) {
                ActionRecallRecord fromDb = toRecord(entity);
                List<ActionRecallRecord> mergedForInstance = findActiveByInstanceId(fromDb.instanceId());
                for (int i = mergedForInstance.size() - 1; i >= 0; i--) {
                    ActionRecallRecord candidate = mergedForInstance.get(i);
                    if (candidate.taskId() == taskId && !isRecalled(candidate.instanceId(), candidate.id())) {
                        return Optional.of(candidate);
                    }
                }
                if (!isRecalled(fromDb.instanceId(), fromDb.id()) && "ACTIVE".equals(fromDb.status())) {
                    return Optional.of(fromDb);
                }
            }
        }
        return Optional.empty();
    }

    /** 方法说明：按任务 ID 查询最近一条台账（含 RECALLED），用于区分“已撤回”与“无可撤回操作”。 */
    public Optional<ActionRecallRecord> findLatestByTaskId(long taskId) {
        ActionRecallRecord cached = latestByTask.getIfPresent(taskId);
        if (cached != null) {
            if (isRecalled(cached.instanceId(), cached.id())) {
                return Optional.of(cached.withStatus("RECALLED"));
            }
            return Optional.of(cached);
        }
        if (mapper != null) {
            ActionRecallRecordEntity entity = mapper.selectLatestByTaskId(taskId);
            if (entity != null) {
                ActionRecallRecord rec = toRecord(entity);
                if (isRecalled(rec.instanceId(), rec.id())) {
                    return Optional.of(rec.withStatus("RECALLED"));
                }
                return Optional.of(rec);
            }
        }
        return Optional.empty();
    }

    /** 方法说明：按流程实例查询当前仍处于 ACTIVE 的全部动作台账（按 id 升序）。 */
    public List<ActionRecallRecord> findActiveByInstanceId(long instanceId) {
        // 以 DB 为基线，再依次叠加 L1 缓存与未刷盘 ChangeSet，后写覆盖先写
        Map<Long, ActionRecallRecord> byId = new LinkedHashMap<>();
        if (mapper != null) {
            List<ActionRecallRecordEntity> rows = mapper.selectActiveByInstanceId(instanceId);
            if (rows != null) {
                for (ActionRecallRecordEntity row : rows) {
                    ActionRecallRecord rec = toRecord(row);
                    byId.put(rec.id(), rec);
                }
            }
        }
        List<ActionRecallRecord> cached = activeByInstance.getIfPresent(instanceId);
        if (cached != null) {
            for (ActionRecallRecord rec : cached) {
                byId.putIfAbsent(rec.id(), rec);
            }
        }
        // 按 LSN 顺序叠加未刷盘台账、撤回标记与补偿激活，同时记录每条记录在未刷盘窗口的最终撤回判定
        Map<Long, Boolean> pendingRecallDecision = new HashMap<>();
        if (pendingChangeStore != null) {
            for (ChangeSet pending : pendingChangeStore.getAll(instanceId)) {
                long pendingLsn = pending.getLsn() == null ? 0L : pending.getLsn();
                for (ActionRecallRecord rec : pending.getActionRecallRecords()) {
                    ActionRecallRecord normalized = pendingLsn > 0 && rec.actionLsn() <= 0
                            ? rec.withActionLsn(pendingLsn)
                            : rec;
                    byId.put(normalized.id(), normalized);
                }
                for (Long recalledId : pending.getRecalledRecordIds()) {
                    byId.remove(recalledId);
                    pendingRecallDecision.put(recalledId, Boolean.TRUE);
                }
                for (Long reactivatedId : pending.getReactivatedRecordIds()) {
                    pendingRecallDecision.put(reactivatedId, Boolean.FALSE);
                    ActionRecallRecord current = byId.get(reactivatedId);
                    if (current != null && !"ACTIVE".equalsIgnoreCase(current.status())) {
                        byId.put(reactivatedId, current.withStatus("ACTIVE"));
                    }
                }
            }
        }
        // 剔除已撤回或非 ACTIVE 的记录并按 id 升序返回不可变快照
        byId.entrySet().removeIf(entry -> {
            Boolean decision = pendingRecallDecision.get(entry.getKey());
            boolean recalled = decision != null
                    ? decision
                    : recalledIds.getIfPresent(entry.getKey()) != null;
            return recalled || !"ACTIVE".equalsIgnoreCase(entry.getValue().status());
        });
        List<ActionRecallRecord> sorted = new ArrayList<>(byId.values());
        sorted.sort(Comparator.comparingLong(ActionRecallRecord::id));
        return List.copyOf(sorted);
    }

    /** 方法说明：查询父流程中针对指定子流程实例的最新一条 ACTIVE SUB_PROCESS_RESUME 记录。 */
    public Optional<ActionRecallRecord> findLatestActiveSubProcessResume(long parentInstanceId, long childInstanceId) {
        List<ActionRecallRecord> active = findActiveByInstanceId(parentInstanceId);
        for (int i = active.size() - 1; i >= 0; i--) {
            ActionRecallRecord rec = active.get(i);
            if ("SUB_PROCESS_RESUME".equals(rec.action()) && rec.taskId() == childInstanceId) {
                return Optional.of(rec);
            }
        }
        if (mapper != null) {
            ActionRecallRecordEntity entity = mapper.selectLatestActiveSubProcessResume(parentInstanceId, childInstanceId);
            if (entity != null) {
                ActionRecallRecord rec = toRecord(entity);
                if (!isRecalled(parentInstanceId, rec.id()) && "ACTIVE".equalsIgnoreCase(rec.status())) {
                    return Optional.of(rec);
                }
            }
        }
        return Optional.empty();
    }

    /** 方法说明：将内存台账转为数据库持久化实体（供 MyBatisStorageSink 批量写入）。 */
    public ActionRecallRecordEntity toEntity(ActionRecallRecord record, long resolvedLsn) {
        ActionRecallRecord normalized = resolvedLsn > 0 && record.actionLsn() <= 0
                ? record.withActionLsn(resolvedLsn)
                : record;
        ActionRecallRecordEntity entity = new ActionRecallRecordEntity();
        entity.setId(normalized.id());
        entity.setInstanceId(normalized.instanceId());
        entity.setTaskId(normalized.taskId());
        entity.setNodeId(normalized.nodeId());
        entity.setNodeDefKey(normalized.nodeDefKey());
        entity.setTokenId(normalized.tokenId());
        entity.setAction(normalized.action());
        entity.setOperatorId(normalized.operatorId() == null ? 0L : normalized.operatorId());
        entity.setStatus(normalized.status());
        entity.setActionLsn(normalized.actionLsn());
        entity.setCreatedAt(normalized.createdAt());
        try {
            entity.setPayloadJson(objectMapper.writeValueAsString(normalized));
        } catch (Exception error) {
            throw new IllegalStateException("序列化动作撤回台账失败 id=" + normalized.id(), error);
        }
        return entity;
    }

    /** 方法说明：将数据库实体反序列化为动作撤回记录，并用列状态与 LSN 修正 JSON 快照。 */
    private ActionRecallRecord toRecord(ActionRecallRecordEntity entity) {
        try {
            ActionRecallRecord parsed = objectMapper.readValue(entity.getPayloadJson(), ActionRecallRecord.class);
            String effectiveStatus = entity.getStatus() == null ? parsed.status() : entity.getStatus();
            ActionRecallRecord adjusted = effectiveStatus.equals(parsed.status())
                    ? parsed
                    : parsed.withStatus(effectiveStatus);
            if (entity.getActionLsn() != null && entity.getActionLsn() > 0 && adjusted.actionLsn() <= 0) {
                adjusted = adjusted.withActionLsn(entity.getActionLsn());
            }
            return adjusted;
        } catch (Exception error) {
            log.error("反序列化动作撤回台账失败 id={} instanceId={}", entity.getId(), entity.getInstanceId(), error);
            throw new IllegalStateException("反序列化动作撤回台账失败 id=" + entity.getId(), error);
        }
    }

    /** 方法说明：结合未刷盘撤回/重激活变更与内存标记判断记录是否已被撤回。 */
    private boolean isRecalled(long instanceId, long recordId) {
        Boolean pendingDecision = null;
        if (pendingChangeStore != null) {
            for (ChangeSet pending : pendingChangeStore.getAll(instanceId)) {
                if (pending.getRecalledRecordIds().contains(recordId)) {
                    pendingDecision = Boolean.TRUE;
                }
                if (pending.getReactivatedRecordIds().contains(recordId)) {
                    pendingDecision = Boolean.FALSE;
                }
            }
        }
        if (pendingDecision != null) {
            return pendingDecision;
        }
        return recalledIds.getIfPresent(recordId) != null;
    }

    /** 方法说明：按记录 ID 去重合并并升序返回新的不可变记录列表。 */
    private static List<ActionRecallRecord> appendDistinctSorted(
            List<ActionRecallRecord> existing, ActionRecallRecord item) {
        Map<Long, ActionRecallRecord> map = new LinkedHashMap<>();
        if (existing != null) {
            existing.forEach(r -> map.put(r.id(), r));
        }
        map.put(item.id(), item);
        List<ActionRecallRecord> result = new ArrayList<>(map.values());
        result.sort(Comparator.comparingLong(ActionRecallRecord::id));
        return List.copyOf(result);
    }

    /** 方法说明：从列表中移除指定 ID 的记录，空列表返回 null 以便缓存移除条目。 */
    private static List<ActionRecallRecord> removeByIds(
            List<ActionRecallRecord> existing, Set<Long> ids) {
        if (existing == null || existing.isEmpty()) {
            return null;
        }
        List<ActionRecallRecord> remaining = new ArrayList<>(existing.size());
        for (ActionRecallRecord item : existing) {
            if (!ids.contains(item.id())) {
                remaining.add(item);
            }
        }
        return remaining.isEmpty() ? null : List.copyOf(remaining);
    }
}
