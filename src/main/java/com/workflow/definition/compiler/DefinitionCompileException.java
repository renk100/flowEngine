/** 模块说明：流程引擎源码文件 DefinitionCompileException.java。 */
package com.workflow.definition.compiler;

/**
 * Compile-time process definition validation error.
 */
public class DefinitionCompileException extends RuntimeException {
/** 方法说明：创建表示流程定义非法的编译异常。 */
    public DefinitionCompileException(String message) {
        super(message);
    }

/** 方法说明：创建表示流程定义非法的编译异常。 */
    public DefinitionCompileException(String message, Throwable cause) {
        super(message, cause);
    }
}
