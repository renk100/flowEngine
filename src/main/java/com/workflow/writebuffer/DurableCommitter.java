/** 模块说明：运行时变更集的最终持久化提交抽象。 */
package com.workflow.writebuffer;

import com.workflow.changeset.ChangeSet;

import java.util.concurrent.CompletableFuture;

/**
 * 将一个 ChangeSet 交给最终存储，并在同一存储事务提交后完成 Future。
 * 生产 MySQL 模式使用它作为请求 ACK 边界；本地 WAL 模式则继续由旧链路负责 ACK。
 */
public interface DurableCommitter extends AutoCloseable {
    /** 方法说明：提交变更集，并在最终存储事务完成后返回持久化 LSN。 */
    CompletableFuture<Long> submit(ChangeSet changeSet);

    /** 方法说明：判断提交队列是否达到高水位，供入口统一背压。 */
    boolean isBackpressured();

    /** 方法说明：释放提交线程和队列资源。 */
    @Override
    void close();
}
