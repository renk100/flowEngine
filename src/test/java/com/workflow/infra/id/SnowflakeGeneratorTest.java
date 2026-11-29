/** 模块说明：流程引擎源码文件 SnowflakeGeneratorTest.java。 */
package com.workflow.infra.id;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SnowflakeGeneratorTest {

    @Test
    /** 方法说明：验证 `generatedIdsAreUniqueAndExposeShardId` 场景下的业务结果和边界行为。 */
    void generatedIdsAreUniqueAndExposeShardId() {
        SnowflakeGenerator generator = new SnowflakeGenerator();
        Set<Long> ids = new HashSet<>();

        for (int i = 0; i < 2000; i++) {
            long id = generator.next(17);
            ids.add(id);
            assertEquals(17, SnowflakeGenerator.extractShard(id));
        }

        assertEquals(2000, ids.size());
    }

    @Test
    /** 方法说明：多节点部署（不同 workerId 的生成器）并发产 ID：全局无碰撞且 workerId 可解析。
     * 这是 P0-1 的回归防线——历史上所有节点硬编码 workerId=0，同毫秒并发会撞主键。 */
    void multiWorkerConcurrentGenerationHasNoCollisions() throws Exception {
        int workers = 4;
        int perWorker = 5000;
        Set<Long> all = Collections.synchronizedSet(new HashSet<>());
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            for (int worker = 0; worker < workers; worker++) {
                final int workerId = worker;
                pool.submit(() -> {
                    SnowflakeGenerator generator = new SnowflakeGenerator();
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int i = 0; i < perWorker; i++) {
                        long id = generator.next(workerId);
                        assertEquals(workerId, SnowflakeGenerator.extractShard(id));
                        all.add(id);
                    }
                });
            }
            start.countDown();
        } finally {
            pool.shutdown();
            assertTrue(pool.awaitTermination(60, TimeUnit.SECONDS));
        }
        assertEquals(workers * perWorker, all.size(), "多 worker 并发生成不得出现重复 ID");
    }

    @Test
    /** 方法说明：workerId 超出 12 位（>4095）必须立即拒绝，防止编码进 ID 后与其它位段串扰。 */
    void rejectsWorkerIdBeyondBitWidth() {
        SnowflakeGenerator generator = new SnowflakeGenerator();
        assertThrows(IllegalArgumentException.class, () -> generator.next(4096));
        assertThrows(IllegalArgumentException.class, () -> generator.next(-1));
    }
}
