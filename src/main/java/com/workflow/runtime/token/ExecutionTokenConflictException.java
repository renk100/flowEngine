/** 模块说明：定义 Token 并发更新冲突异常。 */
package com.workflow.runtime.token;

/**
 * 当旧的 ExecutionToken 快照试图覆盖更新版本时抛出。
 *
 * 依赖说明：该异常只表达运行态持久化 CAS 冲突，由上层转换为可重试的系统繁忙或冲突响应。
 */
public class ExecutionTokenConflictException extends RuntimeException {
    /** 方法说明：使用指定消息创建 Token 并发更新冲突异常。 */
    public ExecutionTokenConflictException(String message) {
        super(message);
    }
}
