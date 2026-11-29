/** 模块说明：流程引擎源码文件 SystemBusyException.java。 */
package com.workflow.resolver;

/**
 * Backpressure exception mapped to WF-3501.
 */
public class SystemBusyException extends RuntimeException {
/** 方法说明：创建表示运行时队列或资源繁忙的异常。 */
    public SystemBusyException(String message) {
        super(message);
    }
}
