/** 模块说明：流程引擎源码文件 WalWriter.java。 */
package com.workflow.wal;

import com.workflow.changeset.ChangeSet;

import java.util.concurrent.CompletableFuture;

/**
 * WAL dependency used by Worker; future completion is the control-plane ACK.
 */
public interface WalWriter {
    /** 方法说明：定义将变更集提交到 WAL 并异步返回日志序号的接口契约。 */
    CompletableFuture<Long> submit(ChangeSet changeSet);
}
