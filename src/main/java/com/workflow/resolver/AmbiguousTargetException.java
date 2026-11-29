/** 模块说明：流程引擎源码文件 AmbiguousTargetException.java。 */
package com.workflow.resolver;

/**
 * Raised when an instance has multiple active nodes and the command omits nodeId.
 */
public class AmbiguousTargetException extends RuntimeException {
/** 方法说明：创建表示命令目标不明确的异常。 */
    public AmbiguousTargetException(String message) {
        super(message);
    }
}
