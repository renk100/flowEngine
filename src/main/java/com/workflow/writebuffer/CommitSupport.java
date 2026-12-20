/** 模块说明：持久化提交器共用的参数校验与 LSN 分配工具。 */
package com.workflow.writebuffer;

import com.workflow.changeset.ChangeSet;

import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;

/**
 * DurableCommitter 各实现的共用前置步骤：校验 ChangeSet、分配 LSN、冻结对象。
 *
 * <p>为什么独立成类：MySqlGroupCommitter 与 AsyncPipelineCommitter 曾各有一份完全相同的
 * 校验/分配代码，任何一处修改不同步都会造成两条持久化链路语义漂移。</p>
 */
final class CommitSupport {
    /** 方法说明：工具类私有构造器，禁止实例化。 */
    private CommitSupport() {
    }

    /**
     * 方法说明：校验并准备 ChangeSet。
     *
     * @return 校验失败时返回已异常完成的 Future（调用方直接返回）；成功时返回 null，
     *         并把 LSN 写入 ChangeSet 后冻结，保证后续阶段只读且 LSN 唯一。
     */
    static CompletableFuture<Long> prepare(ChangeSet changeSet, LongSupplier lsnGenerator) {
        if (changeSet == null || changeSet.getInstanceId() == null) {
            CompletableFuture<Long> failed = new CompletableFuture<>();
            failed.completeExceptionally(new IllegalArgumentException("changeSet.instanceId is required"));
            return failed;
        }
        if (changeSet.getLsn() == null || changeSet.getLsn() <= 0) {
            changeSet.setLsn(lsnGenerator.getAsLong());
        }
        changeSet.freeze();
        return null;
    }
}
