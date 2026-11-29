/** 模块说明：验证 Token 管理器的 Token 创建、Fork 和移动行为。 */
package com.workflow.runtime.token;

import com.workflow.runtime.model.ScopeType;
import com.workflow.runtime.model.TokenState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultExecutionTokenManagerTest {

    @Test
    /** 方法说明：验证 ExecutionTokenManager 使用 ID 生成器创建根 Token。 */
    void startsRootTokenWithGeneratedId() {
        ExecutionTokenManager manager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);

        var root = manager.startRoot("start");

        assertEquals(9001L, root.tokenId());
        assertEquals("start", root.currentNodeKey());
        assertEquals(TokenState.ACTIVE, root.tokenState());
        assertEquals(ScopeType.ROOT, root.scopeType());
    }

    @Test
    /** 方法说明：验证 Fork 会返回更新后的父 Token 和带 parentTokenId 的子 Token。 */
    void forksChildTokensAndKeepsParentImmutable() {
        ExecutionTokenManager manager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        var parent = manager.startRoot("parallel");

        ForkResult fork = manager.fork(parent, List.of("branchA", "branchB"));

        assertTrue(parent.childTokenIds().isEmpty());
        assertEquals(List.of(9002L, 9003L), fork.parent().childTokenIds());
        assertEquals(2, fork.children().size());
        assertEquals(9001L, fork.children().getFirst().parentTokenId());
        assertEquals("branchA", fork.children().getFirst().currentNodeKey());
        assertEquals("branchB", fork.children().get(1).currentNodeKey());
    }

    @Test
    /** 方法说明：验证移动 Token 返回新快照，不修改原 Token。 */
    void movesTokenImmutably() {
        ExecutionTokenManager manager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        var root = manager.startRoot("approve");

        var moved = manager.move(root, "finance");

        assertEquals("approve", root.currentNodeKey());
        assertEquals("finance", moved.currentNodeKey());
    }
}
