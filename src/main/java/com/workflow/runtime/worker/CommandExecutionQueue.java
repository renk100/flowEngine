/** 模块说明：定义单分片命令队列的提交结果和执行任务。 */
package com.workflow.runtime.worker;

import com.workflow.api.dto.Command;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/** 一个待执行的流程命令及其异步结果。 */
public record CommandExecutionQueue(Command command, Supplier<Boolean> action, CompletableFuture<Boolean> result,
                                    long enqueuedNanos) {
    /** 方法说明：创建待执行命令并绑定结果 Future。 */
    public static CommandExecutionQueue of(Command command, Supplier<Boolean> action) {
        return new CommandExecutionQueue(command, action, new CompletableFuture<>(), System.nanoTime());
    }
}
