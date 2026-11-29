/** 模块说明：流程引擎源码文件 WalCapacityExceededException.java。 */
package com.workflow.wal;

/** WAL 达到空间保护水位时抛出的可重试背压异常。 */
public final class WalCapacityExceededException extends RuntimeException {
    /** 方法说明：创建带有当前 WAL 容量保护原因的异常。 */
    public WalCapacityExceededException(String message) {
        super(message);
    }
}
