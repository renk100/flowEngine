/** 模块说明：流程引擎源码文件 WalEntry.java。 */
package com.workflow.wal;

import com.workflow.changeset.ChangeSet;

import java.time.Instant;

/**
 * WAL record abstraction; production implementation reads local files, while MySQL maps it to a queryable mirror.
 */
public record WalEntry(long lsn, int shardKey, ChangeSet changeSet, Instant createdAt) {
}
