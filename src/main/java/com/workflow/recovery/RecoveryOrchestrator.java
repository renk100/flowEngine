/** 模块说明：实现启动时的 WAL 恢复编排，重放未落库变更并重建 Join 半汇聚状态。 */
package com.workflow.recovery;

import com.workflow.persistence.entity.ForkGroupEntity;
import com.workflow.persistence.entity.JoinArrivalEntity;
import com.workflow.persistence.mapper.ForkGroupMapper;
import com.workflow.persistence.mapper.JoinArrivalMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.kernel.WorkflowKernel;
import com.workflow.runtime.recall.RecallRecordStore;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.wal.WalEntry;
import com.workflow.wal.WalRepository;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import com.workflow.changeset.ActionRecallRecord;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.ForkGroupChange;
import com.workflow.changeset.ForkGroupRemoval;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.changeset.JoinArrivalChange;
import com.workflow.changeset.JoinArrivalRemoval;
import com.workflow.runtime.model.ExecutionToken;

/**
 * 启动恢复编排器。
 *
 * 恢复流程：
 * 1. 按分片读取已落库检查点（shard_flush_offset.last_flushed_lsn）。
 * 2. 查询检查点之后 status=0 的 WAL 记录（已确认但未落库）。
 * 3. 将未落库变更集重新投入 WriteBuffer，异步批量补刷到存储；
 *    同时收集其中的 fork 组变更作为 WAL 覆盖层（重放是异步的，内存重建不能只信 DB）。
 * 4. 从 join_arrival 表加载全部半汇聚状态，重建 Kernel 内存 Join 计数。
 * 5. 从 fork_group_state 表加载在途网关 fork 组，合并 WAL 覆盖层后重建 Join 动态所需分支数；
 *    并清理终态实例的残留行（只清终态，活跃实例无论等待多久都保留）。
 *
 * 依赖说明：
 * - StorageSink 提供每个分片的落库检查点。
 * - WalRepository 提供检查点之后的未落库记录。
 * - WriteBuffer 复用正常路径的批量落库与二分隔离。
 * - JoinArrivalMapper 提供持久化的 Join 半汇聚状态。
 * - ForkGroupMapper 提供持久化的网关 fork 组配额（可选项，未注入时跳过）。
 * - WorkflowKernel 接收重建后的 Join 半汇聚 Token ID 与 fork 组配额。
 */
public class RecoveryOrchestrator {
    private static final Logger log = LoggerFactory.getLogger(RecoveryOrchestrator.class);

    private final WalRepository walRepository;
    private final StorageSink storageSink;
    private final WriteBuffer writeBuffer;
    private final JoinArrivalMapper joinArrivalMapper;
    private final WorkflowKernel kernel;
    private final EngineMetrics metrics;
    private final ExecutionTokenRepository executionTokenRepository;
    /** 网关 fork 组 Mapper：可选注入；未注入时跳过 fork 组重建（兼容旧测试/扩展方）。 */
    private volatile ForkGroupMapper forkGroupMapper;
    /** 终态实例 fork 组残留保留天数；活跃实例（status=0）不受该值影响。 */
    private volatile int forkGroupRetentionDays = 7;
    /** 待落库运行时缓存：重放未落库 WAL 时同步回填，填补“重启完成到 WriteBuffer 刷完 DB”窗口期缺口。 */
    private volatile PendingChangeStore pendingChangeStore;
    /** 动作级撤回台账存储：可选注入；重启重放未落库 WAL 时同步重建内存撤回态与抑制屏障。 */
    private volatile RecallRecordStore recallRecordStore;

    /** 方法说明：注入恢复所需的 WAL、存储、缓冲区和 Join 状态依赖。 */
    public RecoveryOrchestrator(
            WalRepository walRepository,
            StorageSink storageSink,
            WriteBuffer writeBuffer,
            JoinArrivalMapper joinArrivalMapper,
            WorkflowKernel kernel) {
        this(walRepository, storageSink, writeBuffer, joinArrivalMapper, kernel, null);
    }

    /** 方法说明：初始化带恢复指标的恢复编排器，旧构造函数保持兼容。 */
    public RecoveryOrchestrator(
            WalRepository walRepository,
            StorageSink storageSink,
            WriteBuffer writeBuffer,
            JoinArrivalMapper joinArrivalMapper,
            WorkflowKernel kernel,
            EngineMetrics metrics) {
        this(walRepository, storageSink, writeBuffer, joinArrivalMapper, kernel, metrics, null);
    }

    /** 方法说明：初始化带 Token 快照 WAL 恢复能力的恢复编排器。 */
    public RecoveryOrchestrator(
            WalRepository walRepository,
            StorageSink storageSink,
            WriteBuffer writeBuffer,
            JoinArrivalMapper joinArrivalMapper,
            WorkflowKernel kernel,
            EngineMetrics metrics,
            ExecutionTokenRepository executionTokenRepository) {
        if (walRepository == null) {
            throw new IllegalArgumentException("walRepository is required");
        }
        if (storageSink == null) {
            throw new IllegalArgumentException("storageSink is required");
        }
        if (writeBuffer == null) {
            throw new IllegalArgumentException("writeBuffer is required");
        }
        this.walRepository = walRepository;
        this.storageSink = storageSink;
        this.writeBuffer = writeBuffer;
        this.joinArrivalMapper = joinArrivalMapper;
        this.kernel = kernel;
        this.metrics = metrics;
        this.executionTokenRepository = executionTokenRepository;
    }

    /** 方法说明：注入网关 fork 组 Mapper；未注入时跳过配额重建（兼容旧测试/扩展方）。 */
    public void setForkGroupMapper(ForkGroupMapper mapper) {
        this.forkGroupMapper = mapper;
    }

    /** 方法说明：设置终态实例 fork 组残留保留天数，必须为正数。 */
    public void setForkGroupRetentionDays(int days) {
        if (days <= 0) {
            throw new IllegalArgumentException("forkGroupRetentionDays must be positive");
        }
        this.forkGroupRetentionDays = days;
    }

    /** 方法说明：注入待落库缓存；恢复重放未落库 WAL 时同步回填，直至 WriteBuffer 落库后自动清理。 */
    public void setPendingChangeStore(PendingChangeStore pendingChangeStore) {
        this.pendingChangeStore = pendingChangeStore;
    }

    /** 方法说明：注入动作级撤回台账存储；重启重放未落库 WAL 时同步恢复撤回台账与陈旧完成事件屏障。 */
    public void setRecallRecordStore(RecallRecordStore recallRecordStore) {
        this.recallRecordStore = recallRecordStore;
    }

    /** 方法说明：启动时执行恢复编排：重放 WAL、清理残留，并重建 Join/fork 组内存状态。 */
    public void recover() {
        long start = System.currentTimeMillis();
        ForkGroupReplay forkGroupReplay = new ForkGroupReplay();
        JoinArrivalReplay joinArrivalReplay = new JoinArrivalReplay();
        int replayed = replayUnflushedChanges(forkGroupReplay, joinArrivalReplay);
        // 先清理终态实例的残留，避免把已结束流程的 fork 组加载进 Kernel；
        // 活跃实例（status=0）无论等待多久都不会被清理。
        int purged = purgeTerminalForkGroups();
        int joinArrivals = rebuildJoinArrivals(joinArrivalReplay);
        int forkGroups = rebuildForkGroups(forkGroupReplay);
        log.info("恢复编排完成 replayed={} joinArrivals={} forkGroups={} purgedForkGroups={} elapsedMs={}",
                replayed, joinArrivals, forkGroups, purged, System.currentTimeMillis() - start);
    }

    /** 方法说明：按分片重放检查点之后的未落库变更集，返回重放数量，并收集 fork 组与 Join 半汇聚覆盖层。 */
    private int replayUnflushedChanges(ForkGroupReplay forkGroupReplay, JoinArrivalReplay joinArrivalReplay) {
        int replayed = 0;
        List<Integer> activeShards = walRepository.selectUnflushedShardKeys();
        for (int shardKey : activeShards) {
            try {
                long checkpoint = storageSink.lastCheckpoint(shardKey);
                List<WalEntry> entries = walRepository.selectUnflushedSinceLsn(shardKey, checkpoint);
                for (WalEntry entry : entries) {
                    entry.changeSet().setLsn(entry.lsn());
                    replayTokenSnapshots(entry);
                    collectForkGroupReplay(entry.changeSet(), forkGroupReplay);
                    collectJoinArrivalReplay(entry.changeSet(), joinArrivalReplay);
                    // 先回填 PendingChangeStore 与 RecallRecordStore 再入队 WriteBuffer，确保刷盘后的 evict 严格晚于 update
                    if (pendingChangeStore != null) {
                        pendingChangeStore.update(entry.changeSet().getInstanceId(), entry.changeSet());
                    }
                    replayRecallRecords(entry);
                    enqueueRecoveryChange(shardKey, entry.changeSet());
                    if (metrics != null) {
                        metrics.recoveryReplayed();
                    }
                }
                if (!entries.isEmpty()) {
                    log.info("恢复编排重放分片 shardKey={} checkpoint={} count={}",
                            shardKey, checkpoint, entries.size());
                }
                replayed += entries.size();
            } catch (Exception error) {
                log.error("恢复编排分片失败，拒绝以不完整状态启动 shardKey={} errorType={} message={}",
                        shardKey, error.getClass().getSimpleName(), error.getMessage());
                throw new IllegalStateException("WAL 恢复失败，分片未完成回放 shardKey=" + shardKey, error);
            }
        }
        return replayed;
    }

    /**
     * 方法说明：恢复时遇到有界队列满，先同步刷出旧数据再重试，禁止静默丢弃 WAL。
     *
     * 恢复阶段的 ChangeSet 已经获得 WAL 确认；如果直接忽略 REJECTED_FULL，系统会在
     * 启动后永久缺少一段已确认状态。刷盘仍失败时直接阻止启动，由上层健康检查将实例
     * 保持为不可服务状态，等待数据库恢复后重启或重新恢复。
     */
    private void enqueueRecoveryChange(int shardKey, ChangeSet changeSet) {
        for (int attempt = 0; attempt < 2; attempt++) {
            if (writeBuffer.offer(changeSet) == WriteBuffer.OfferResult.ACCEPTED) {
                return;
            }
            writeBuffer.flushShard(shardKey);
        }
        throw new IllegalStateException("恢复 ChangeSet 无法进入写缓冲区 shardKey=" + shardKey
                + " lsn=" + changeSet.getLsn());
    }

    /** 方法说明：按 WAL LSN 重放 Token 快照，恢复父子树和循环计数。 */
    private void replayTokenSnapshots(WalEntry entry) {
        if (executionTokenRepository == null) {
            return;
        }
        for (var tokenSnapshot : entry.changeSet().getTokenSnapshots()) {
            executionTokenRepository.saveIfNewer(entry.changeSet().getInstanceId(), entry.lsn(), tokenSnapshot);
        }
    }

    /** 方法说明：将未落库 WAL 中的动作级撤回台账、RECALLED 标记与复活屏障回填至 RecallRecordStore。 */
    private void replayRecallRecords(WalEntry entry) {
        RecallRecordStore store = this.recallRecordStore;
        if (store == null) {
            return;
        }
        ChangeSet cs = entry.changeSet();
        long lsn = entry.lsn();
        if (!cs.getRecalledRecordIds().isEmpty()) {
            store.markRecalledInMemory(cs.getRecalledRecordIds());
            if (lsn > 1L) {
                store.recordRecalledBarrierLsn(cs.getInstanceId(), lsn - 1L);
            }
        }
        InstanceStatusChange statusChange = cs.getInstanceStatusChange();
        if (statusChange != null
                && "RUNNING".equalsIgnoreCase(statusChange.newStatus())
                && isTerminalStatusForRecall(statusChange.oldStatus())
                && lsn > 1L) {
            store.recordRecalledBarrierLsn(cs.getInstanceId(), lsn - 1L);
        }
        Set<Long> reactivatedSet = cs.getReactivatedRecordIds().isEmpty()
                ? Set.of()
                : new HashSet<>(cs.getReactivatedRecordIds());
        for (ActionRecallRecord rec : cs.getActionRecallRecords()) {
            ActionRecallRecord normalized = (lsn > 0L && rec.actionLsn() <= 0L)
                    ? rec.withActionLsn(lsn)
                    : rec;
            if (reactivatedSet.contains(normalized.id())) {
                store.restoreRecalledInMemory(normalized);
            } else {
                store.recordCommitted(normalized);
            }
        }
    }

    /** 方法说明：判断实例状态字符串是否属于终态，用于识别终态复活并回填撤回屏障。 */
    private static boolean isTerminalStatusForRecall(String status) {
        return "COMPLETED".equalsIgnoreCase(status)
                || "REJECTED".equalsIgnoreCase(status)
                || "CANCELED".equalsIgnoreCase(status)
                || "TERMINATED".equalsIgnoreCase(status)
                || "FAILED".equalsIgnoreCase(status);
    }

    /** 方法说明：从 join_arrival 表加载半汇聚状态并与 WAL 覆盖层合并，重建 Kernel Join 计数，返回重建数量。 */
    private int rebuildJoinArrivals(JoinArrivalReplay replay) {
        if (kernel == null) {
            return 0;
        }
        // 先加载数据库半汇聚到达，再按 WAL 覆盖层先移除旧到达再加新增到达
        Map<JoinGroupKey, Set<Long>> merged = new LinkedHashMap<>();
        int dbRowsCount = 0;
        if (joinArrivalMapper != null) {
            List<JoinArrivalEntity> rows = joinArrivalMapper.selectAll();
            dbRowsCount = rows.size();
            for (JoinArrivalEntity row : rows) {
                JoinGroupKey key = new JoinGroupKey(row.getInstanceId(), row.getJoinNodeKey());
                merged.computeIfAbsent(key, k -> new LinkedHashSet<>()).add(row.getTokenId());
            }
        }
        for (var entry : replay.removals.entrySet()) {
            Set<Long> tokens = merged.get(entry.getKey());
            if (tokens != null) {
                tokens.removeAll(entry.getValue());
                if (tokens.isEmpty()) {
                    merged.remove(entry.getKey());
                }
            }
        }
        for (var entry : replay.additions.entrySet()) {
            merged.computeIfAbsent(entry.getKey(), k -> new LinkedHashSet<>()).addAll(entry.getValue());
        }
        // 将合并结果逐条回填 Kernel 内存 Join 到达，返回重建执行数
        int seeded = 0;
        for (var entry : merged.entrySet()) {
            JoinGroupKey key = entry.getKey();
            for (Long tokenId : entry.getValue()) {
                kernel.seedJoinArrival(key.instanceId(), key.joinNodeKey(), tokenId);
                seeded++;
            }
        }
        if (seeded > 0 || !replay.removals.isEmpty()) {
            log.debug("恢复编排重建 Join 半汇聚 joinGroups={} executions={} dbRows={} walAddGroups={} walRemoveGroups={}",
                    merged.size(), seeded, dbRowsCount, replay.additions.size(), replay.removals.size());
        }
        return seeded;
    }

    /** 方法说明：从 WAL 变更集中收集 Join 半汇聚覆盖层（按实例+网关节点顺序叠加到达与移除）。 */
    private void collectJoinArrivalReplay(ChangeSet changeSet, JoinArrivalReplay replay) {
        for (JoinArrivalChange arrival : changeSet.getJoinArrivals()) {
            if (arrival.instanceId() == null || arrival.joinNodeKey() == null || arrival.tokenId() == null) {
                continue;
            }
            JoinGroupKey key = new JoinGroupKey(arrival.instanceId(), arrival.joinNodeKey());
            replay.additions.computeIfAbsent(key, k -> new LinkedHashSet<>()).add(arrival.tokenId());
            Set<Long> removed = replay.removals.get(key);
            if (removed != null) {
                removed.remove(arrival.tokenId());
                if (removed.isEmpty()) {
                    replay.removals.remove(key);
                }
            }
        }
        for (JoinArrivalRemoval removal : changeSet.getJoinArrivalRemovals()) {
            if (removal.instanceId() == null || removal.joinNodeKey() == null || removal.tokenIds().isEmpty()) {
                continue;
            }
            JoinGroupKey key = new JoinGroupKey(removal.instanceId(), removal.joinNodeKey());
            Set<Long> added = replay.additions.get(key);
            if (added != null) {
                added.removeAll(removal.tokenIds());
                if (added.isEmpty()) {
                    replay.additions.remove(key);
                }
            }
            replay.removals.computeIfAbsent(key, k -> new LinkedHashSet<>()).addAll(removal.tokenIds());
        }
    }

    /** 方法说明：从 WAL 变更集中收集 fork 组覆盖层，同一 forkTokenId 后写覆盖先写。 */
    private void collectForkGroupReplay(ChangeSet changeSet, ForkGroupReplay replay) {
        for (ForkGroupChange change : changeSet.getForkGroupChanges()) {
            replay.upserts.put(change.forkTokenId(), ForkGroupEntity.from(change));
            replay.removals.remove(change.forkTokenId());
        }
        for (ForkGroupRemoval removal : changeSet.getForkGroupRemovals()) {
            replay.upserts.remove(removal.forkTokenId());
            replay.removals.add(removal.forkTokenId());
        }
        // 同步收集 Token 快照，供重建嵌套 fork 组的外层父 Token ID 与网关节点 key 使用。
        for (ExecutionToken snapshot : changeSet.getTokenSnapshots()) {
            if (snapshot != null) {
                replay.tokenSnapshots.put(snapshot.tokenId(), snapshot);
            }
        }
    }

    /**
     * 方法说明：合并 fork_group_state 与 WAL 覆盖层，重建 Kernel 的 expected/dropped 配额。
     *
     * <p>为什么需要 WAL 覆盖层：检查点之后的 fork/剔除/收敛变更已写入 WAL，但重放采用
     * 异步补刷。若内存重建只读 DB，恰好会在\"WAL 已确认、DB 未落库\"的崩溃窗口漏掉
     * 最后一次配额，重启后 Join 又会退化为 required=1。覆盖层按 forkTokenId 只保留
     * 最后动作，不增加任何数据库往返。</p>
     */
    private int rebuildForkGroups(ForkGroupReplay replay) {
        if (kernel == null) {
            return 0;
        }
        Map<Long, ForkGroupEntity> merged = new LinkedHashMap<>();
        ForkGroupMapper mapper = this.forkGroupMapper;
        if (mapper != null) {
            for (ForkGroupEntity row : mapper.selectAll()) {
                merged.put(row.getForkTokenId(), row);
            }
        }
        // WAL 覆盖层比 DB 行更新：先压掉未落库的收敛删除，再覆盖未落库的配额变更。
        merged.keySet().removeAll(replay.removals);
        merged.putAll(replay.upserts);
        for (ForkGroupEntity row : merged.values()) {
            long forkTokenId = row.getForkTokenId();
            kernel.seedForkGroup(forkTokenId, row.getExpectedCount(), row.getDroppedCount());
            ExecutionToken anchor = replay.tokenSnapshots.get(forkTokenId);
            if (anchor == null && executionTokenRepository != null) {
                anchor = executionTokenRepository.findById(forkTokenId)
                        .map(com.workflow.runtime.token.StoredExecutionToken::token)
                        .orElse(null);
            }
            if (anchor != null) {
                kernel.seedForkGroupMeta(forkTokenId, anchor.parentTokenId(), anchor.currentNodeKey());
            }
        }
        if (!merged.isEmpty()) {
            log.debug("恢复编排重建网关 fork 组 count={} walOverlay={} walRemovals={}",
                    merged.size(), replay.upserts.size(), replay.removals.size());
        }
        return merged.size();
    }

    /**
     * 方法说明：清理终态实例（或实例行已不存在）且超过保留期的 fork 组残留。
     *
     * <p>正常收敛的 fork 组在 Join 完成时已即时删除；这里只兜底实例撤销、异常终止等
     * 未走正常路径的残留。SQL 显式排除 RUNNING（status=0），因此不会误删长时间
     * 停在审批/Join 的活跃实例。</p>
     */
    private int purgeTerminalForkGroups() {
        ForkGroupMapper mapper = this.forkGroupMapper;
        if (mapper == null) {
            return 0;
        }
        LocalDateTime cutoff = LocalDateTime.now().minusDays(forkGroupRetentionDays);
        int purged = mapper.deleteTerminalInstancesBefore(cutoff);
        if (purged > 0) {
            log.info("恢复编排清理终态实例 fork 组残留 count={} cutoff={}", purged, cutoff);
        }
        return purged;
    }

    /**
     * 恢复重放收集的 fork 组覆盖层。
     *
     * <p>只含\"WAL 已确认、DB 未必已落库\"的最后动作：{@code upserts} 是最终配额，
     * {@code removals} 是已收敛删除。两者互斥，由收集顺序保证。</p>
     */
    private static final class ForkGroupReplay {
        /** key = forkTokenId，value = 最终配额快照。 */
        private final Map<Long, ForkGroupEntity> upserts = new LinkedHashMap<>();
        /** 已收敛的 forkTokenId，用于压掉 DB 中尚未刷掉的旧行。 */
        private final Set<Long> removals = new LinkedHashSet<>();
        /** key = tokenId，value = WAL 最新 Token 快照（用于恢复嵌套 fork 的外层父 ID 与网关节点 key）。 */
        private final Map<Long, ExecutionToken> tokenSnapshots = new LinkedHashMap<>();
    }

    /** 方法说明：Join 半汇聚分组键：实例 ID 与 Join 节点 key。 */
    private record JoinGroupKey(long instanceId, String joinNodeKey) {
    }

    /** 恢复重放收集的 Join 半汇聚覆盖层（按实例与 Join 节点维护未落库的到达与撤销/收敛集合）。 */
    private static final class JoinArrivalReplay {
        private final Map<JoinGroupKey, Set<Long>> additions = new LinkedHashMap<>();
        private final Map<JoinGroupKey, Set<Long>> removals = new LinkedHashMap<>();
    }
}
