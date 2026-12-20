package com.workflow.wal;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.InstanceStartChange;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 本地 WAL 的持久化语义测试：批量追加、重启读取和坏尾恢复。 */
class FileWalRepositoryTest {

    @Test
    /** 方法说明：批量追加 LSN 由雪花序列生成的 WAL 记录，关闭重开后按分片完整重放。 */
    void appendsSnowflakeRecordsAndReplaysAfterReopen() throws Exception {
        Path directory = Files.createTempDirectory("workflow-wal-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong ids = new AtomicLong(1000L);
        FileWalRepository first = new FileWalRepository(directory, 4096, objectMapper, ids::incrementAndGet);

        List<Long> sameShard = sameShardInstances(11L, 2);
        ChangeSet firstChange = changeSet(sameShard.get(0));
        ChangeSet secondChange = changeSet(sameShard.get(1));
        // 同一分片追加两条记录，LSN 由注入的雪花序列递增生成
        List<Long> lsns = first.appendBatch(0, List.of(firstChange, secondChange));
        assertEquals(2, lsns.size());
        assertTrue(lsns.get(0) >= 1001L);
        first.close();

        // 以同一目录重新打开 WAL，验证重启后按实例分片完整重放
        FileWalRepository reopened = new FileWalRepository(directory, 4096, objectMapper, ids::incrementAndGet);
        int shard = com.workflow.common.ShardHash.shardOf(sameShard.get(0), 4096);
        List<WalEntry> entries = reopened.selectUnflushedSinceLsn(shard, 0L);
        assertEquals(2, entries.size());
        assertEquals(sameShard.get(0), entries.getFirst().changeSet().getInstanceId());
        assertEquals(sameShard.get(1), entries.getLast().changeSet().getInstanceId());
        reopened.close();
    }

    @Test
    /** 方法说明：WAL 文件尾部出现不完整记录时截断坏尾并保留此前完整记录。 */
    void truncatesIncompleteTailAndKeepsCompletedRecords() throws Exception {
        Path directory = Files.createTempDirectory("workflow-wal-tail-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong ids = new AtomicLong(3000L);
        FileWalRepository writer = new FileWalRepository(directory, 4096, objectMapper, ids::incrementAndGet);
        writer.appendBatch(0, List.of(changeSet(21L)));
        writer.close();
        int shard = com.workflow.common.ShardHash.shardOf(21L, 4096);
        // 在完整日志尾部追加残缺字节，模拟写入过程中断电留下的半条记录
        Files.write(directory.resolve("wal.log"), new byte[]{1, 2, 3}, StandardOpenOption.APPEND);

        // 重新打开仓库应截断坏尾，同时保留此前已完成写入的记录
        FileWalRepository reader = new FileWalRepository(directory, 4096, objectMapper, ids::incrementAndGet);
        assertEquals(1, reader.selectUnflushedSinceLsn(shard, 0L).size());
        reader.close();
    }

    @Test
    /** 方法说明：多个 WAL 段可以并行追加，重启扫描仍按实例分片完整重放。 */
    void replaysSegmentedWalFiles() throws Exception {
        Path directory = Files.createTempDirectory("workflow-wal-segments-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong ids = new AtomicLong(5000L);
        FileWalRepository writer = new FileWalRepository(directory, 4096, 2, objectMapper, ids::incrementAndGet);
        writer.appendBatch(0, List.of(changeSet(31L)));
        writer.appendBatch(1, List.of(changeSet(32L)));
        writer.close();

        assertTrue(Files.exists(directory.resolve("wal-0.log")));
        assertTrue(Files.exists(directory.resolve("wal-1.log")));
        FileWalRepository reader = new FileWalRepository(directory, 4096, 2, objectMapper, ids::incrementAndGet);
        assertEquals(1, reader.selectUnflushedSinceLsn(com.workflow.common.ShardHash.shardOf(31L, 4096), 0L).size());
        assertEquals(1, reader.selectUnflushedSinceLsn(com.workflow.common.ShardHash.shardOf(32L, 4096), 0L).size());
        reader.close();
    }

    @Test
    /** 方法说明：验证不同 WAL 段可并行追加且重启后全部记录可恢复，防止仓库级锁重新串行化。 */
    void appendsDifferentSegmentsConcurrently() throws Exception {
        Path directory = Files.createTempDirectory("workflow-wal-concurrent-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong ids = new AtomicLong(10_000L);
        FileWalRepository repository = new FileWalRepository(directory, 4096, 2,
                objectMapper, ids::incrementAndGet);
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            var first = workers.submit(() -> repository.appendBatch(0,
                    java.util.stream.LongStream.range(1, 101).mapToObj(this::changeSet).toList()));
            var second = workers.submit(() -> repository.appendBatch(1,
                    java.util.stream.LongStream.range(101, 201).mapToObj(this::changeSet).toList()));
            first.get();
            second.get();
            int recovered = repository.selectUnflushedShardKeys().stream()
                    .mapToInt(shard -> repository.selectUnflushedSinceLsn(shard, 0L).size())
                    .sum();
            assertEquals(200, recovered);
        } finally {
            workers.shutdownNow();
            repository.close();
        }
    }

    @Test
    /** 方法说明：验证 GC 只删除同一分片中已被 checkpoint 覆盖的连续前缀。 */
    void garbageCollectsConfirmedPrefixAndRetainsUnflushedSuffix() throws Exception {
        Path directory = Files.createTempDirectory("workflow-wal-gc-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong ids = new AtomicLong(7000L);
        FileWalRepository repository = new FileWalRepository(directory, 4096, objectMapper, ids::incrementAndGet);

        List<Long> sameShard = sameShardInstances(1L, 3);
        List<ChangeSet> changes = List.of(changeSet(sameShard.get(0)), changeSet(sameShard.get(1)),
                changeSet(sameShard.get(2)));
        List<Long> lsns = repository.appendBatch(0, changes);
        long before = Files.size(directory.resolve("wal.log"));
        int shard = com.workflow.common.ShardHash.shardOf(sameShard.get(0), 4096);

        assertEquals(2L, repository.garbageCollect(Map.of(shard, lsns.get(1))));
        assertTrue(Files.size(directory.resolve("wal.log")) < before);
        assertEquals(List.of(sameShard.get(2)), repository.selectUnflushedSinceLsn(shard, 0L).stream()
                .map(entry -> entry.changeSet().getInstanceId()).toList());
        repository.close();
    }

    @Test
    /** 方法说明：验证没有对应分片 checkpoint 时 GC 不会越权删除 WAL。 */
    void garbageCollectDoesNotDeleteUnknownShardRecords() throws Exception {
        Path directory = Files.createTempDirectory("workflow-wal-gc-safe-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong ids = new AtomicLong(8000L);
        FileWalRepository repository = new FileWalRepository(directory, 4096, objectMapper, ids::incrementAndGet);
        repository.appendBatch(0, List.of(changeSet(5L)));
        int shard = com.workflow.common.ShardHash.shardOf(5L, 4096);

        assertEquals(0L, repository.garbageCollect(Map.of((shard + 1) % 4096, Long.MAX_VALUE)));
        assertEquals(1, repository.selectUnflushedSinceLsn(shard, 0L).size());
        repository.close();
    }

    @Test
    /** 方法说明：验证整段 WAL 完成刷盘后优先清空复用，后续追加仍可正常恢复。 */
    void recyclesFullyFlushedSegmentForNextAppend() throws Exception {
        Path directory = Files.createTempDirectory("workflow-wal-recycle-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong ids = new AtomicLong(8500L);
        FileWalRepository repository = new FileWalRepository(directory, 4096, objectMapper, ids::incrementAndGet);
        List<Long> firstLsns = repository.appendBatch(0, List.of(changeSet(15L)));
        Path wal = directory.resolve("wal.log");
        assertTrue(Files.size(wal) > 0L);

        int shard = com.workflow.common.ShardHash.shardOf(15L, 4096);
        assertEquals(1L, repository.garbageCollect(Map.of(shard, firstLsns.getFirst())));
        assertEquals(0L, Files.size(wal));

        repository.appendBatch(0, List.of(changeSet(16L)));
        assertEquals(1, repository.selectUnflushedSinceLsn(com.workflow.common.ShardHash.shardOf(16L, 4096), 0L).size());
        repository.close();
    }

    @Test
    /** 方法说明：验证 WAL 达到硬上限时在写入前拒绝，避免先写坏文件再暴露满盘错误。 */
    void rejectsBatchBeforeWalCapacityIsExceeded() throws Exception {
        Path directory = Files.createTempDirectory("workflow-wal-capacity-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        FileWalRepository repository = new FileWalRepository(directory, 4096, 1,
                objectMapper, () -> 9000L, 1L, 0L);

        assertThrows(WalCapacityExceededException.class,
                () -> repository.appendBatch(0, List.of(changeSet(9L))));
        assertEquals(0L, Files.size(directory.resolve("wal.log")));
        repository.close();
    }

    @Test
    /** 方法说明：验证 WAL 中 InstanceStartChange.businessKey 经刷盘序列化与重启扫描后完整保留。 */
    void preservesInstanceStartBusinessKeyAcrossWalReopen() throws Exception {
        Path directory = Files.createTempDirectory("workflow-wal-bizkey-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong ids = new AtomicLong(8000L);
        FileWalRepository writer = new FileWalRepository(directory, 4096, objectMapper, ids::incrementAndGet);

        ChangeSet startChange = changeSet(42L);
        startChange.setInstanceStartChange(new InstanceStartChange(
                42L, 700L, 1, 88L, "RUNNING", Map.of("amount", 100),
                LocalDateTime.now(), 9042L, null, null, 0, "WAL-BIZ-42"));
        writer.appendBatch(0, List.of(startChange));
        writer.close();

        FileWalRepository reopened = new FileWalRepository(directory, 4096, objectMapper, ids::incrementAndGet);
        int shard = com.workflow.common.ShardHash.shardOf(42L, 4096);
        List<WalEntry> recovered = reopened.selectUnflushedSinceLsn(shard, 0L);
        assertEquals(1, recovered.size());
        InstanceStartChange recoveredStart = recovered.getFirst().changeSet().getInstanceStartChange();
        assertEquals(42L, recoveredStart.instanceId());
        assertEquals("WAL-BIZ-42", recoveredStart.businessKey());
        reopened.close();
    }

    /** 方法说明：构造 count 个与 base 同分片的实例 ID（fmix64 均匀哈希对连续小整数有生日碰撞）。 */
    private static List<Long> sameShardInstances(long base, int count) {
        int shard = com.workflow.common.ShardHash.shardOf(base, 4096);
        List<Long> ids = new ArrayList<>();
        ids.add(base);
        long candidate = base + 1;
        while (ids.size() < count) {
            if (com.workflow.common.ShardHash.shardOf(candidate, 4096) == shard) {
                ids.add(candidate);
            }
            candidate++;
        }
        return ids;
    }

    /** 方法说明：构造仅设置实例 ID 的最小变更集。 */
    private ChangeSet changeSet(long instanceId) {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        return changeSet;
    }
}
