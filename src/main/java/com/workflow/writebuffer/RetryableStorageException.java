/** 模块说明：标识数据库瞬时故障，WriteBuffer 必须保留原 ChangeSet 重试而不能死信。 */
package com.workflow.writebuffer;

/** 可重试存储异常，例如连接瞬断、死锁或临时不可用。 */
public class RetryableStorageException extends RuntimeException {
    /** 方法说明：创建带底层原因的可重试存储异常。 */
    public RetryableStorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
