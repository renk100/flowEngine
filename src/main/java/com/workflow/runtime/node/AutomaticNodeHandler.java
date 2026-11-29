/** 模块说明：定义 SERVICE_TASK、SCRIPT、TIMER 的受控执行扩展点。 */
package com.workflow.runtime.node;

/**
 * 自动节点处理器契约。
 *
 * 外部副作用必须由业务方注入幂等处理器；Workflow Kernel 不允许直接执行任意脚本、
 * 反射或网络调用。处理器返回的 ChangeSet 和信号会与本次 WAL 一起持久化。
 */
@FunctionalInterface
public interface AutomaticNodeHandler {
    /** 方法说明：执行一个已通过白名单注册的自动节点。 */
    NodeExecutionResult execute(NodeExecutionCommand command);
}
