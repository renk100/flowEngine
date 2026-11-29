/** 模块说明：流程引擎源码文件 WalGroupCommitTest.java。 */
package com.workflow.wal;

import com.workflow.TestDoubles;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.common.enums.TaskStatus;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WalGroupCommitTest {

    @Test
    /** 方法说明：验证 `persistsBatchAndCompletesEachFutureWithOrderedLsn` 场景下的业务结果和边界行为。 */
    void persistsBatchAndCompletesEachFutureWithOrderedLsn() {
        var repository = TestDoubles.walRepository();
        WalGroupCommitDispatcher dispatcher = WalGroupCommitDispatcher.inMemory(
                repository, 2, 32, Duration.ofMillis(5));

        List<CompletableFuture<Long>> futures = IntStream.range(0, 20)
                .mapToObj(i -> dispatcher.submit(taskApproved(1L, 10L, 100L + i)))
                .toList();
        List<Long> lsns = futures.stream().map(CompletableFuture::join).toList();
        dispatcher.shutdown();

        assertEquals(20, new HashSet<>(lsns).size());
        assertEquals(20, lsns.size());
        assertEquals(IntStream.rangeClosed(1, 20).mapToLong(i -> i).boxed().toList(), lsns);
    }

/** 方法说明：验证 `taskApproved` 场景下的业务结果和边界行为。 */
    private static ChangeSet taskApproved(Long instanceId, Long nodeId, Long taskId) {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        changeSet.setNodeId(nodeId);
        changeSet.getTaskChanges().add(new TaskStatusChange(
                taskId, TaskStatus.PENDING.code, TaskStatus.APPROVED.code, 0L));
        return changeSet;
    }
}
