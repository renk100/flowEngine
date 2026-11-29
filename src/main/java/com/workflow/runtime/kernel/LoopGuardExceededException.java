/** 模块说明：表示流程自动循环超过编译制品声明的最大回合数。 */
package com.workflow.runtime.kernel;

/** 不可重试的流程定义运行时保护异常，避免坏定义耗尽 Worker。 */
public class LoopGuardExceededException extends RuntimeException {
    /** 方法说明：创建包含节点和执行标识的循环保护异常。 */
    public LoopGuardExceededException(String message) {
        super(message);
    }
}
