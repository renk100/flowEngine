/** 模块说明：实现运行时状态缓存，保存 ACK 后但尚未落库的 ChangeSet。 */
package com.workflow.runtime.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.InstanceStartChange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * 运行时状态缓存，保存每个实例尚未刷入 MySQL 的全部 ChangeSet。
 *
 * 依赖说明：
 * - KernelCommandSubmitter 在 ACK 后调用 update 写入最新 ChangeSet。
 * - 强一致查询路径通过 get 读取未落库的变更，叠加在 DB 基线上返回。
 * - WriteBuffer flush 完成后调用 evict 清理（DB 已有最新数据）。
 * - 解决 WAL 确认到 WriteBuffer 落库之间的读一致窗口。
 */
public class PendingChangeStore {
    private static final Logger log = LoggerFactory.getLogger(PendingChangeStore.class);
    private final ConcurrentHashMap<Long, ConcurrentSkipListMap<Long, ChangeSet>> pendingChanges = new ConcurrentHashMap<>();
    /** 未落库启动变更的 businessKey 二级索引（随 WriteBuffer 落库 evict 自动清理，无容量/TTL 驱逐）。 */
    private final ConcurrentHashMap<String, InstanceStartChange> pendingStartsByBusinessKey = new ConcurrentHashMap<>();
    /** 每个实例已确认落库驱逐的最大 LSN（防止晚到的重复 update 重新塞回已刷盘变更）。 */
    private final Cache<Long, Long> maxEvictedLsn = Caffeine.newBuilder()
            .maximumSize(200_000)
            .expireAfterWrite(Duration.ofMinutes(10))
            .build();

    /** 方法说明：ACK 后写入最新 ChangeSet，并建立未落库 businessKey 索引供幂等与强一致查询复用。 */
    public void update(Long instanceId, ChangeSet changeSet) {
        if (instanceId == null || changeSet == null) {
            return;
        }
        long order = changeSet.getLsn() == null ? Long.MAX_VALUE : changeSet.getLsn();
        // 与 evict 共享同实例 compute 锁，避免刚索引尚未入桶或刚入桶即被清理的竞态
        pendingChanges.compute(instanceId, (key, existing) -> {
            if (order != Long.MAX_VALUE) {
                Long evicted = maxEvictedLsn.getIfPresent(instanceId);
                if (evicted != null && order <= evicted) {
                    return existing;
                }
            }
            ConcurrentSkipListMap<Long, ChangeSet> bucket =
                    existing == null ? new ConcurrentSkipListMap<>() : existing;
            bucket.put(order, changeSet);
            InstanceStartChange start = changeSet.getInstanceStartChange();
            if (start != null && start.businessKey() != null && !start.businessKey().isBlank()) {
                pendingStartsByBusinessKey.putIfAbsent(start.businessKey(), start);
            }
            return bucket;
        });
        log.debug("运行时状态缓存更新 instanceId={} lsn={} taskChanges={}",
                instanceId, changeSet.getLsn(), changeSet.getTaskChanges().size());
    }

    /** 方法说明：按客户端 businessKey 查询已确认 WAL 但尚未落库的启动变更，填补刷盘窗口期幂等缺口。 */
    public Optional<InstanceStartChange> findStartByBusinessKey(String businessKey) {
        if (businessKey == null || businessKey.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(pendingStartsByBusinessKey.get(businessKey));
    }

    /** 方法说明：读取实例的待落库 ChangeSet，不存在时返回空。 */
    public Optional<ChangeSet> get(Long instanceId) {
        var changes = pendingChanges.get(instanceId);
        return changes == null || changes.isEmpty()
                ? Optional.empty() : Optional.ofNullable(changes.lastEntry().getValue());
    }

    /** 方法说明：返回实例所有未刷盘变更，查询侧一次读取后在内存合并，避免重复查库。 */
    public List<ChangeSet> getAll(Long instanceId) {
        var changes = pendingChanges.get(instanceId);
        return changes == null || changes.isEmpty()
                ? List.of() : List.copyOf(new ArrayList<>(changes.values()));
    }

    /** 方法说明：获取所有实例当前未刷盘变更的只读快照，供跨实例列表查询在读库前固定覆盖基线（消除读库期间 evict 竞态）。 */
    public Map<Long, List<ChangeSet>> snapshotAll() {
        if (pendingChanges.isEmpty()) {
            return Map.of();
        }
        Map<Long, List<ChangeSet>> snapshot = new HashMap<>();
        pendingChanges.forEach((instanceId, bucket) -> {
            if (bucket != null && !bucket.isEmpty()) {
                List<ChangeSet> copy = List.copyOf(new ArrayList<>(bucket.values()));
                if (!copy.isEmpty()) {
                    snapshot.put(instanceId, copy);
                }
            }
        });
        return snapshot;
    }

    /** 方法说明：WriteBuffer flush 完成后清理缓存，同步摘除对应 businessKey 二级索引避免内存泄漏。 */
    public void evict(Long instanceId) {
        var removed = pendingChanges.remove(instanceId);
        if (removed != null && !removed.isEmpty()) {
            removed.values().forEach(this::clearBusinessKeyIndex);
            log.debug("运行时状态缓存清理 instanceId={} count={}", instanceId, removed.size());
        }
    }

    /**
     * 仅当缓存中的变更不新于已刷盘 LSN 时清理。
     *
     * 同一实例可能连续产生多个 ChangeSet：旧批次刷盘完成时，缓存里可能已经放入新批次。
     * 无条件 remove 会把新变更一起删掉，导致强一致查询短暂回退到旧数据库状态。
     */
    public void evict(Long instanceId, long flushedLsn) {
        if (instanceId == null) {
            return;
        }
        pendingChanges.compute(instanceId, (key, current) -> {
            maxEvictedLsn.asMap().merge(instanceId, flushedLsn, Math::max);
            if (current == null) {
                return null;
            }
            var flushedHead = current.headMap(flushedLsn, true);
            flushedHead.values().forEach(this::clearBusinessKeyIndex);
            flushedHead.clear();
            if (current.isEmpty()) {
                return null;
            }
            log.debug("运行时状态缓存按 LSN 清理 instanceId={} flushedLsn={} remaining={}",
                    instanceId, flushedLsn, current.size());
            return current;
        });
    }

    /** 按值精确移除 businessKey 索引，避免误删同键下其他实例的映射。 */
    private void clearBusinessKeyIndex(ChangeSet changeSet) {
        InstanceStartChange start = changeSet.getInstanceStartChange();
        if (start != null && start.businessKey() != null) {
            pendingStartsByBusinessKey.remove(start.businessKey(), start);
        }
    }

    /** 方法说明：返回当前缓存中待落库的实例数量。 */
    public int size() {
        return pendingChanges.size();
    }
}
