/** 模块说明：验证 Token 仓库边界。 */
package com.workflow.runtime.token;

import com.workflow.TestDoubles;
import com.workflow.runtime.model.ExecutionToken;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExecutionTokenRepositoryTest {

    @Test
    /** 方法说明：验证仓库可按 Token ID 和实例 ID 保存查询 Token 快照。 */
    void savesAndLoadsExecutionTokenSnapshots() {
        ExecutionTokenRepository repository = TestDoubles.executionTokenRepository();
        ExecutionToken root = ExecutionToken.root(9001L, "start");
        ExecutionToken child = ExecutionToken.child(9002L, 9001L, "branch", root.scopeType());

        repository.save(1001L, 10L, root);
        repository.save(1001L, 11L, child);

        assertEquals(root, repository.findById(9001L).orElseThrow().token());
        assertEquals(10L, repository.findById(9001L).orElseThrow().lastAppliedLsn());
        assertEquals(List.of(9001L, 9002L), repository.findByInstanceId(1001L).stream()
                .map(StoredExecutionToken::token)
                .map(ExecutionToken::tokenId)
                .toList());
    }

    @Test
    /** 方法说明：验证仓库按 Token ID 覆盖最新快照和 LSN。 */
    void overwritesExistingTokenSnapshot() {
        ExecutionTokenRepository repository = TestDoubles.executionTokenRepository();

        repository.save(1001L, 10L, ExecutionToken.root(9001L, "start"));
        repository.save(1001L, 12L, ExecutionToken.root(9001L, "next"));

        StoredExecutionToken stored = repository.findById(9001L).orElseThrow();
        assertEquals("next", stored.token().currentNodeKey());
        assertEquals(12L, stored.lastAppliedLsn());
    }

    @Test
    /** 方法说明：验证旧 LSN 不能覆盖新快照，只有更高 LSN 才能推进 Token 状态。 */
    void savesOnlyWhenLsnIsNewerThanStoredSnapshot() {
        ExecutionTokenRepository repository = TestDoubles.executionTokenRepository();

        assertTrue(repository.saveIfNewer(1001L, 10L, ExecutionToken.root(9001L, "start")));
        assertTrue(repository.saveIfNewer(1001L, 12L, ExecutionToken.root(9001L, "next")));
        assertTrue(!repository.saveIfNewer(1001L, 11L, ExecutionToken.root(9001L, "stale")));

        StoredExecutionToken stored = repository.findById(9001L).orElseThrow();
        assertEquals(12L, stored.lastAppliedLsn());
        assertEquals("next", stored.token().currentNodeKey());
    }

    @Test
    /** 方法说明：验证查询结果不可被调用方修改，避免仓库内部状态泄漏。 */
    void returnsImmutableInstanceQueryResult() {
        ExecutionTokenRepository repository = TestDoubles.executionTokenRepository();
        repository.save(1001L, 10L, ExecutionToken.root(9001L, "start"));

        List<StoredExecutionToken> results = repository.findByInstanceId(1001L);

        assertThrows(UnsupportedOperationException.class, () -> results.add(results.getFirst()));
        assertTrue(repository.findByInstanceId(1002L).isEmpty());
    }
}
