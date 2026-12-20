/** 模块说明：验证 Token 不可变模型的基础语义。 */
package com.workflow.runtime.model;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExecutionTokenModelTest {

    @Test
    /** 方法说明：验证 Fork 只产生新的 Token 快照，不修改父 Token。 */
    void executionTokenForkCreatesChildTokensWithoutMutatingParent() {
        ExecutionToken root = ExecutionToken.root(9001L, "start");

        ExecutionToken forked = root.withChildren(List.of(9002L, 9003L));

        assertTrue(root.childTokenIds().isEmpty());
        assertEquals(List.of(9002L, 9003L), forked.childTokenIds());
        assertEquals(TokenState.ACTIVE, forked.tokenState());
        assertEquals(ScopeType.ROOT, forked.scopeType());
    }

    @Test
    /** 方法说明：验证 Token 在执行图上移动时保持不可变语义。 */
    void executionTokenMovesCurrentNodeImmutably() {
        ExecutionToken root = ExecutionToken.root(9001L, "approve");

        ExecutionToken moved = root.moveTo("finance");

        assertEquals("approve", root.currentNodeKey());
        assertEquals("finance", moved.currentNodeKey());
    }

    @Test
    /** 方法说明：验证 Token 跨节点移动时清零 loopCounter，同节点自环移动时保留 loopCounter。 */
    void moveToResetsLoopCounterAcrossNodesButPreservesOnSelfLoop() {
        ExecutionToken looping = ExecutionToken.root(9002L, "approve").withLoopCounter(2);

        ExecutionToken selfMoved = looping.moveTo("approve");
        ExecutionToken crossMoved = looping.moveTo("finance");

        assertEquals(2, selfMoved.loopCounter());
        assertEquals(0, crossMoved.loopCounter());
    }
}
