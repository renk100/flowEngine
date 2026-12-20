/** 模块说明：验证启动恢复编排重放未落库变更并重建 Join 半汇聚状态。 */
package com.workflow.recovery;

import com.workflow.TestDoubles;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.ForkGroupChange;
import com.workflow.changeset.ForkGroupRemoval;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.changeset.JoinArrivalChange;
import com.workflow.changeset.JoinArrivalRemoval;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.recall.RecallRecordStore;
import com.workflow.persistence.entity.ForkGroupEntity;
import com.workflow.persistence.entity.JoinArrivalEntity;
import com.workflow.persistence.mapper.ForkGroupMapper;
import com.workflow.persistence.mapper.JoinArrivalMapper;
import com.workflow.runtime.kernel.WorkflowKernel;
import com.workflow.runtime.kernel.KernelResult;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.wal.WalRepository;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 测试类说明：覆盖 WAL 重放补刷与 Join 到达记录重建两条恢复路径。 */
class RecoveryOrchestratorTest {

    /** 方法说明：验证检查点之后未落库变更被重放补刷，Join 半汇聚状态被重建到 Kernel。 */
    @Test
    void recoverReplaysUnflushedChangesAndRebuildsJoinArrivals() {
        WalRepository wal = TestDoubles.walRepository();

        ChangeSet flushed = new ChangeSet();
        flushed.setInstanceId(101L);
        flushed.setNodeId(1L);
        flushed.setTraceId("trace-1");
        ChangeSet unflushed = new ChangeSet();
        unflushed.setInstanceId(102L);
        unflushed.setNodeId(2L);
        unflushed.setTraceId("trace-2");
        ChangeSet otherShard = new ChangeSet();
        otherShard.setInstanceId(103L);
        otherShard.setNodeId(3L);
        otherShard.setTraceId("trace-3");

        wal.appendBatch(0, List.of(flushed, unflushed));
        wal.appendBatch(1, List.of(otherShard));

        RecordingSink sink = new RecordingSink();
        try (WriteBuffer writeBuffer = new WriteBuffer(sink, 100, null)) {
            RecordingKernel kernel = new RecordingKernel();
            RecoveryOrchestrator orchestrator = new RecoveryOrchestrator(
                    wal, sink, writeBuffer, fakeJoinArrivalMapper(), kernel);
            orchestrator.setForkGroupMapper(fakeForkGroupMapper());

            orchestrator.recover();

            // 手动触发各分片刷盘，验证检查点之后的重放变更已补刷到存储。
            for (int shardKey = 0; shardKey < com.workflow.common.Constants.SHARD_COUNT; shardKey++) {
                writeBuffer.flushShard(shardKey);
            }

            // 分片 0 检查点为 1，仅重放 lsn=2；分片 1 检查点为 0，重放 lsn=3。
            assertEquals(Set.of(unflushed.getLsn(), otherShard.getLsn()), sink.writtenLsns);
            assertEquals(Set.of(2L, 3L), sink.writtenLsns);
            assertTrue(sink.deadLetters.isEmpty());

            // Join 半汇聚记录全部重建到 Kernel。
            assertEquals(2, kernel.seeded.size());
            assertTrue(kernel.seeded.contains("101:join-approval:1001"));
            assertTrue(kernel.seeded.contains("101:join-approval:1002"));

            // fork 组配额也必须重建，否则重启后 Join 会退化成 required=1
            assertEquals(List.of("1001:3:1"), kernel.seededForkGroups);
        }
    }

    /**
     * 方法说明：验证 WAL 覆盖层优先于 DB 旧值——重放是异步补刷，内存重建不能只信数据库。
     * 场景覆盖三种最后动作：DB 旧配额被 WAL 更新覆盖、WAL 新增未落库配额、WAL 收敛删除压掉 DB 残留行。
     */
    @Test
    void recoverAppliesWalForkGroupOverlayOverPersistedRows() {
        WalRepository wal = TestDoubles.walRepository();
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(102L);
        changeSet.addForkGroupChange(new ForkGroupChange(102L, 1001L, 3, 2));
        changeSet.addForkGroupChange(new ForkGroupChange(102L, 2002L, 2, 0));
        changeSet.addForkGroupRemoval(new ForkGroupRemoval(102L, 3003L));
        wal.appendBatch(0, List.of(changeSet));

        RecordingSink sink = new RecordingSink(true);
        try (WriteBuffer writeBuffer = new WriteBuffer(sink, 100, null)) {
            RecordingKernel kernel = new RecordingKernel();
            RecoveryOrchestrator orchestrator = new RecoveryOrchestrator(
                    wal, sink, writeBuffer, null, kernel);
            orchestrator.setForkGroupMapper(forkGroupMapperWithRows(List.of(
                    forkGroupRow(1001L, 3, 1), forkGroupRow(3003L, 2, 0))));

            orchestrator.recover();

            // 1001 用 WAL 的 dropped=2；2002 是 WAL 新增；3003 已被 WAL 收敛删除，不能复活。
            assertEquals(List.of("1001:3:2", "2002:2:0"), kernel.seededForkGroups);
        }
    }

    @Test
    /** 方法说明：验证 WAL 中携带的 Token 快照在恢复时按 LSN 重建。 */
    void recoverReplaysTokenSnapshots() {
        WalRepository wal = TestDoubles.walRepository();
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(201L);
        changeSet.addTokenSnapshot(ExecutionToken.root(9201L, "approval", 9L, 1));
        wal.appendBatch(0, List.of(changeSet));
        RecordingSink sink = new RecordingSink(true);
        var executionRepository = TestDoubles.executionTokenRepository();
        try (WriteBuffer writeBuffer = new WriteBuffer(sink, 100, null)) {
            new RecoveryOrchestrator(wal, sink, writeBuffer, fakeJoinArrivalMapper(), null, null,
                    executionRepository).recover();
            assertEquals("approval", executionRepository.findById(9201L).orElseThrow().token().currentNodeKey());
        }
    }

    @Test
    /** 方法说明：恢复重建嵌套 fork 组时必须同时恢复外层父 Token 与网关节点 key：
     *  WAL 未落库 Token 快照优先，缺失快照时回查 execution_token 仓库兜底。 */
    void recoverSeedsNestedForkGroupMetaFromWalAndTokenRepository() {
        WalRepository wal = TestDoubles.walRepository();
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(101L);
        changeSet.addTokenSnapshot(new ExecutionToken(
                1001L, 1500L, List.of(1002L, 1003L), "inclusive_gateway_1",
                com.workflow.runtime.model.TokenState.WAITING,
                com.workflow.runtime.model.ScopeType.ROOT, 0, 0));
        wal.appendBatch(0, List.of(changeSet));

        var executionRepository = TestDoubles.executionTokenRepository();
        executionRepository.save(101L, 1L, new ExecutionToken(
                2002L, 1600L, List.of(2003L, 2004L), "parallel_gateway_1",
                com.workflow.runtime.model.TokenState.WAITING,
                com.workflow.runtime.model.ScopeType.ROOT, 0, 0));

        RecordingSink sink = new RecordingSink(true);
        try (WriteBuffer writeBuffer = new WriteBuffer(sink, 100, null)) {
            RecordingKernel kernel = new RecordingKernel();
            RecoveryOrchestrator orchestrator = new RecoveryOrchestrator(
                    wal, sink, writeBuffer, null, kernel, null, executionRepository);
            orchestrator.setForkGroupMapper(forkGroupMapperWithRows(List.of(
                    forkGroupRow(1001L, 2, 0), forkGroupRow(2002L, 4, 0))));

            orchestrator.recover();

            assertTrue(kernel.seededForkMeta.contains("1001:1500:inclusive_gateway_1"),
                    "WAL Token 快照应恢复内层 fork 的外层父 Token 与网关 key，实际=" + kernel.seededForkMeta);
            assertTrue(kernel.seededForkMeta.contains("2002:1600:parallel_gateway_1"),
                    "缺失 WAL 快照时应回查 execution_token 恢复 fork 元数据，实际=" + kernel.seededForkMeta);
        }
    }

    @Test
    /** 方法说明：验证崩溃恢复重放未落库 WAL 后，businessKey 立即可在 PendingChangeStore 命中，直到刷盘完成后自动摘除。 */
    void recoverPopulatesPendingChangeStoreForUnflushedBusinessKeyUntilFlushed() {
        WalRepository wal = TestDoubles.walRepository();
        ChangeSet startChange = new ChangeSet();
        startChange.setInstanceId(305L);
        startChange.setInstanceStartChange(new InstanceStartChange(
                305L, 700L, 1, 88L, "RUNNING", Map.of(), LocalDateTime.now(),
                9305L, null, null, 0, "RECOVER-BIZ-305"));
        int shard = com.workflow.common.ShardHash.shardOf(305L, com.workflow.common.Constants.SHARD_COUNT);
        wal.appendBatch(shard, List.of(startChange));

        RecordingSink sink = new RecordingSink(true);
        PendingChangeStore pendingChangeStore = new PendingChangeStore();
        try (WriteBuffer writeBuffer = new WriteBuffer(sink, 100, pendingChangeStore)) {
            RecoveryOrchestrator orchestrator = new RecoveryOrchestrator(
                    wal, sink, writeBuffer, fakeJoinArrivalMapper(), null);
            orchestrator.setPendingChangeStore(pendingChangeStore);

            orchestrator.recover();

            // WriteBuffer 尚未刷库前，businessKey 必须立刻通过 PendingChangeStore 对外可见
            assertTrue(pendingChangeStore.findStartByBusinessKey("RECOVER-BIZ-305").isPresent());
            assertEquals(305L, pendingChangeStore.findStartByBusinessKey("RECOVER-BIZ-305").orElseThrow().instanceId());

            writeBuffer.flushShard(shard);
            // WriteBuffer 刷盘完成后，evict 自动清理索引，此时查询切回 DB
            assertTrue(sink.writtenLsns.contains(startChange.getLsn()));
            assertTrue(pendingChangeStore.findStartByBusinessKey("RECOVER-BIZ-305").isEmpty());
        }
    }

    @Test
    /** 方法说明：F-R2-05 验证崩溃重启重放未落库撤回 WAL 后（WriteBuffer 尚未刷入 DB），RecallRecordStore 立刻拦截陈旧完成回调。 */
    void recoverSyncsRecallRecordsAndSuppressesStaleCompletionBeforeFlush() {
        WalRepository wal = TestDoubles.walRepository();
        long childId = 408L;
        int shard = com.workflow.common.ShardHash.shardOf(childId, com.workflow.common.Constants.SHARD_COUNT);
        // 第 1 条已落库（lsn=1），第 2 条撤回复活 WAL 尚未落库（lsn > 1）：含 recalledRecordIds 与 COMPLETED->RUNNING
        ChangeSet alreadyFlushed = new ChangeSet();
        alreadyFlushed.setInstanceId(childId);
        ChangeSet unflushedRecall = new ChangeSet();
        unflushedRecall.setInstanceId(childId);
        unflushedRecall.addRecalledRecordId(9408L);
        unflushedRecall.setInstanceStatusChange(new InstanceStatusChange("COMPLETED", "RUNNING"));
        wal.appendBatch(shard, List.of(alreadyFlushed, unflushedRecall));

        RecordingSink sink = new RecordingSink(false);
        PendingChangeStore pendingChangeStore = new PendingChangeStore();
        RecallRecordStore recallRecordStore = new RecallRecordStore(pendingChangeStore);
        try (WriteBuffer writeBuffer = new WriteBuffer(sink, 100, pendingChangeStore)) {
            RecoveryOrchestrator orchestrator = new RecoveryOrchestrator(
                    wal, sink, writeBuffer, fakeJoinArrivalMapper(), null);
            orchestrator.setPendingChangeStore(pendingChangeStore);
            orchestrator.setRecallRecordStore(recallRecordStore);

            orchestrator.recover();

            // WriteBuffer 尚未刷库，且原动作记录未随本 WAL 重放：仍必须拦住早于 recall LSN 的陈旧完成事件
            assertTrue(recallRecordStore.isCompletionLsnRecalled(childId, alreadyFlushed.getLsn()));
            // 新周期（大于 recall LSN）完成事件不得被误拦截
            assertFalse(recallRecordStore.isCompletionLsnRecalled(childId, unflushedRecall.getLsn() + 1L));
        }
    }

    @Test
    /** 方法说明：崩溃恢复重建 Join 半汇聚状态时，必须叠加未落库 WAL 中的到达新增与撤回移除。 */
    void recoverAppliesUnflushedJoinArrivalAdditionsAndRemovalsOverlay() {
        WalRepository wal = TestDoubles.walRepository();
        long instanceId = 101L;
        int shard = com.workflow.common.ShardHash.shardOf(instanceId, com.workflow.common.Constants.SHARD_COUNT);

        // lsn=1 已在 DB（checkpoint=1）：DB 中有 token 1001 和 1002
        ChangeSet flushed = new ChangeSet();
        flushed.setInstanceId(instanceId);
        // lsn=2 未落库：token 1001 被撤回（JoinArrivalRemoval）
        ChangeSet recalled = new ChangeSet();
        recalled.setInstanceId(instanceId);
        recalled.getJoinArrivalRemovals().add(new JoinArrivalRemoval(instanceId, "join-approval", List.of(1001L)));
        // lsn=3 未落库：新到达 token 1003（JoinArrivalChange）
        ChangeSet newArrival = new ChangeSet();
        newArrival.setInstanceId(instanceId);
        newArrival.getJoinArrivals().add(new JoinArrivalChange(instanceId, "join-approval", 1003L));
        wal.appendBatch(shard, List.of(flushed, recalled, newArrival));

        RecordingKernel kernel = new RecordingKernel();
        RecordingSink sink = new RecordingSink(false);
        try (WriteBuffer writeBuffer = new WriteBuffer(sink, 100)) {
            RecoveryOrchestrator orchestrator = new RecoveryOrchestrator(
                    wal, sink, writeBuffer, fakeJoinArrivalMapper(), kernel);
            orchestrator.recover();
        }

        // DB 1001 被 WAL 移除，DB 1002 保留，WAL 1003 新增
        assertEquals(Set.of("101:join-approval:1002", "101:join-approval:1003"), Set.copyOf(kernel.seeded));
    }

    /** 方法说明：返回内置 2 条 Join 半汇聚记录的 Mapper 替身。 */
    private static JoinArrivalMapper fakeJoinArrivalMapper() {
        return new JoinArrivalMapper() {
            /** 方法说明：内存替身返回批量插入数量，不实际落库。 */
            @Override
            public int batchInsertIgnore(List<JoinArrivalEntity> entities) {
                return entities.size();
            }

            /** 方法说明：内存替身返回待删除 Token 数量。 */
            @Override
            public int batchDeleteByInstanceAndJoin(Long instanceId, String joinNodeKey, List<Long> tokenIds) {
                return tokenIds.size();
            }

            /** 方法说明：统计到达记录的替身实现，固定返回 0。 */
            @Override
            public int countArrival(Long instanceId, String joinNodeKey, Long tokenId) {
                return 0;
            }

            /** 方法说明：返回预置的两条 Join 半汇聚记录。 */
            @Override
            public List<JoinArrivalEntity> selectAll() {
                JoinArrivalEntity first = new JoinArrivalEntity();
                first.setInstanceId(101L);
                first.setJoinNodeKey("join-approval");
                first.setTokenId(1001L);
                first.setArrivedAt(LocalDateTime.now());
                JoinArrivalEntity second = new JoinArrivalEntity();
                second.setInstanceId(101L);
                second.setJoinNodeKey("join-approval");
                second.setTokenId(1002L);
                second.setArrivedAt(LocalDateTime.now());
                return List.of(first, second);
            }
        };
    }

    /** 方法说明：返回内置 1 条在途 fork 组记录的 Mapper 替身。 */
    private static ForkGroupMapper fakeForkGroupMapper() {
        return forkGroupMapperWithRows(List.of(forkGroupRow(1001L, 3, 1)));
    }

    /** 方法说明：构造指定行集合的 fork 组 Mapper 替身，selectAll 原样返回。 */
    private static ForkGroupMapper forkGroupMapperWithRows(List<ForkGroupEntity> rows) {
        return new ForkGroupMapper() {
            /** 方法说明：内存替身返回批量 upsert 数量。 */
            @Override
            public int batchUpsert(List<ForkGroupEntity> entities) {
                return entities.size();
            }

            /** 方法说明：内存替身返回待删除 fork token 数量。 */
            @Override
            public int batchDeleteByForkTokenIds(List<Long> forkTokenIds) {
                return forkTokenIds.size();
            }

            /** 方法说明：原样返回构造时传入的 fork 组记录。 */
            @Override
            public List<ForkGroupEntity> selectAll() {
                return rows;
            }

            /** 方法说明：清理终态历史实例的桩实现，固定返回 0。 */
            @Override
            public int deleteTerminalInstancesBefore(LocalDateTime cutoff) {
                return 0;
            }
        };
    }

    /** 方法说明：构造一条 fork_group_state 行，避免测试重复设置字段。 */
    private static ForkGroupEntity forkGroupRow(long forkTokenId, int expectedCount, int droppedCount) {
        ForkGroupEntity entity = new ForkGroupEntity();
        entity.setForkTokenId(forkTokenId);
        entity.setInstanceId(101L);
        entity.setExpectedCount(expectedCount);
        entity.setDroppedCount(droppedCount);
        return entity;
    }

    /** 方法说明：记录写入 LSN 集合与死信数量的存储替身。 */
    private static final class RecordingSink implements StorageSink {
        private final Set<Long> writtenLsns = ConcurrentHashMap.newKeySet();
        private final List<ChangeSet> deadLetters = new CopyOnWriteArrayList<>();
        private final boolean emptyCheckpoint;

        /** 方法说明：构造使用默认检查点（分片 0 已落库 lsn=1）的记录 Sink。 */
        private RecordingSink() {
            this(false);
        }

        /** 方法说明：构造可配置检查点是否全为空的记录 Sink。 */
        private RecordingSink(boolean emptyCheckpoint) {
            this.emptyCheckpoint = emptyCheckpoint;
        }

        /** 方法说明：记录批次中成功写入的 ChangeSet LSN 集合。 */
        @Override
        public void write(int shardKey, List<ChangeSet> batch) {
            batch.forEach(changeSet -> writtenLsns.add(changeSet.getLsn()));
        }

        /** 方法说明：记录进入死信的 ChangeSet。 */
        @Override
        public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) {
            deadLetters.add(changeSet);
        }

        /** 方法说明：返回预设分片检查点：默认分片 0 为 1，其余及空检查点模式为 0。 */
        @Override
        public long lastCheckpoint(int shardKey) {
            // 分片 0 已落库 lsn=1，分片 1 及其余分片检查点为 0。
            return !emptyCheckpoint && shardKey == 0 ? 1L : 0L;
        }
    }

    /** 方法说明：记录 seedJoinArrival 调用序列的 Kernel 替身。 */
    private static final class RecordingKernel implements WorkflowKernel {
        private final List<String> seeded = new CopyOnWriteArrayList<>();
        private final List<String> seededForkGroups = new CopyOnWriteArrayList<>();
        private final List<String> seededForkMeta = new CopyOnWriteArrayList<>();

        /** 方法说明：测试替身不执行调度，调用即抛出 UnsupportedOperationException。 */
        @Override
        public KernelResult dispatch(NodeExecutionCommand command) {
            throw new UnsupportedOperationException("测试替身不执行调度");
        }

        /** 方法说明：记录 Join 到达种子调用序列。 */
        @Override
        public void seedJoinArrival(Long instanceId, String joinNodeKey, long tokenId) {
            seeded.add(instanceId + ":" + joinNodeKey + ":" + tokenId);
        }

        /** 方法说明：记录 fork 组计数种子调用序列。 */
        @Override
        public void seedForkGroup(long forkTokenId, int expectedCount, int droppedCount) {
            seededForkGroups.add(forkTokenId + ":" + expectedCount + ":" + droppedCount);
        }

        /** 方法说明：记录 fork 组元数据种子调用序列。 */
        @Override
        public void seedForkGroupMeta(long forkTokenId, Long outerParentTokenId, String forkNodeKey) {
            seededForkMeta.add(forkTokenId + ":" + outerParentTokenId + ":" + forkNodeKey);
        }
    }
}
