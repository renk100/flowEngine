/** 临时证明实验：验证"应用批次大小 = 在途并发数"的论断。
 * A) 全部在途（submit 后不 join，最后统一 join）：若批次回到 maxBatchSize=200、吞吐回到
 *    直接 appendBatch 水平，则证明台阶 1 的下降完全由在途并发限制造成（负载语义）。
 * B) 并发梯度（16/64/256 caller 一次一单）：验证吞吐随在途线性增长。 */
package com.workflow.acceptance;

import com.workflow.changeset.ChangeSet;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import com.workflow.wal.FileWalRepository;
import com.workflow.wal.WalGroupCommitDispatcher;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/** 证明实验：批次大小 = 在途并发数；默认关闭，与 WAL benchmark 同开关。 */
@EnabledIfEnvironmentVariable(named = "WORKFLOW_RUN_LOCAL_WAL_BENCHMARK", matches = "true")
class WalBatchLimitProofTest {

    /** 方法说明：证明实验：对比全部在途与 16/64/256 并发调用方下的 WAL 批次大小和吞吐。 */
    @Test
    void provesBatchSizeEqualsInFlightConcurrency() throws Exception {
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        int total = 3000;
        int channels = 1;
        int maxBatch = 200;

        // A) 全部在途：3000 条全部 submit（不等 Future），最后统一 join
        Path dirA = Files.createTempDirectory("wal-proof-a-");
        FileWalRepository repoA = new FileWalRepository(dirA, 4096, channels, objectMapper,
                new AtomicLong(1_000_000L)::incrementAndGet);
        RecordingWalRepository recordingA = new RecordingWalRepository(repoA);
        WalGroupCommitDispatcher dispatcherA = WalGroupCommitDispatcher.inMemory(
                recordingA, channels, maxBatch, Duration.ofMillis(2));
        List<ChangeSet> changesA = ApplicationBenchmarkWorkload.create(total, 90_000_000_000L, "proof-a");
        List<CompletableFuture<Long>> futures = new ArrayList<>(total);
        long started = System.nanoTime();
        for (ChangeSet changeSet : changesA) {
            futures.add(dispatcherA.submit(changeSet));
        }
        for (CompletableFuture<Long> future : futures) {
            future.join();
        }
        long elapsedA = System.nanoTime() - started;
        dispatcherA.shutdown();
        repoA.close();
        int p50A = percentileInt(recordingA.batchSizes, 0.50);
        int maxA = recordingA.batchSizes.stream().mapToInt(Integer::intValue).max().orElse(0);
        System.out.printf("wal-proof all-in-flight count=%d batches=%d batchP50=%d batchMax=%d "
                        + "elapsedMs=%.2f throughputPerSecond=%.2f%n",
                total, recordingA.batchSizes.size(), p50A, maxA,
                elapsedA / 1_000_000.0, total * 1_000_000_000.0 / elapsedA);

        // B) 并发梯度：16/64/256 caller 一次一单
        for (int callers : new int[]{16, 64, 256}) {
            Path dirB = Files.createTempDirectory("wal-proof-b-");
            FileWalRepository repoB = new FileWalRepository(dirB, 4096, channels, objectMapper,
                    new AtomicLong(2_000_000L)::incrementAndGet);
            RecordingWalRepository recordingB = new RecordingWalRepository(repoB);
            WalGroupCommitDispatcher dispatcherB = WalGroupCommitDispatcher.inMemory(
                    recordingB, channels, maxBatch, Duration.ofMillis(2));
            List<ChangeSet> changesB = ApplicationBenchmarkWorkload.create(total, 100_000_000_000L, "proof-b-" + callers);
            ExecutorService pool = Executors.newFixedThreadPool(callers);
            long startedB = System.nanoTime();
            List<CompletableFuture<Void>> submissions = changesB.stream()
                    .map(changeSet -> CompletableFuture.runAsync(
                            () -> dispatcherB.submit(changeSet).join(), pool))
                    .toList();
            CompletableFuture.allOf(submissions.toArray(CompletableFuture[]::new)).join();
            long elapsedB = System.nanoTime() - startedB;
            dispatcherB.shutdown();
            pool.shutdownNow();
            repoB.close();
            int p50B = percentileInt(recordingB.batchSizes, 0.50);
            System.out.printf("wal-proof one-at-a-time callers=%d batches=%d batchP50=%d "
                            + "throughputPerSecond=%.2f%n",
                    callers, recordingB.batchSizes.size(), p50B,
                    total * 1_000_000_000.0 / elapsedB);
        }
    }

    /** 方法说明：对批次大小列表计算指定分位值。 */
    private static int percentileInt(List<Integer> values, double ratio) {
        if (values.isEmpty()) return 0;
        List<Integer> ordered = new ArrayList<>(values);
        ordered.sort(Integer::compareTo);
        int index = Math.min(ordered.size() - 1, (int) Math.ceil(ratio * ordered.size()) - 1);
        return ordered.get(Math.max(0, index));
    }

    /** 记录批次大小的测试替身（复用 LocalFileWalBenchmarkTest 的模式）。 */
    static class RecordingWalRepository implements com.workflow.wal.WalRepository {
        private final FileWalRepository delegate;
        final List<Integer> batchSizes = new ArrayList<>();

        /** 方法说明：构造记录批次大小的 WAL 仓库替身。 */
        RecordingWalRepository(FileWalRepository delegate) {
            this.delegate = delegate;
        }

        /** 方法说明：记录批次大小后委托给文件 WAL 仓库写入。 */
        @Override
        public List<Long> appendBatch(int shardKey, List<ChangeSet> batch) {
            batchSizes.add(batch.size());
            return delegate.appendBatch(shardKey, batch);
        }

        /** 方法说明：委托文件 WAL 仓库查询未刷盘记录。 */
        @Override
        public List<com.workflow.wal.WalEntry> selectUnflushedSinceLsn(int shardKey, long sinceLsn) {
            return delegate.selectUnflushedSinceLsn(shardKey, sinceLsn);
        }
    }
}
