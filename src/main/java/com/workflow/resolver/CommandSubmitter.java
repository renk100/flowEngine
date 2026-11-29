/** 模块说明：流程引擎源码文件 CommandSubmitter.java。 */
package com.workflow.resolver;

import com.workflow.api.dto.Command;

/**
 * Boundary between resolver and worker pool.
 */
@FunctionalInterface
public interface CommandSubmitter {
    /** 方法说明：定义命令提交到运行时处理队列的接口契约。 */
    boolean submit(Command command);

    /** 方法说明：触发实例的异步流转续跑（ASYNC 模式决策单元提交后调用）；
     * 默认空实现保持既有实现方（测试替身/简配装配）向后兼容。 */
    default void triggerAsyncContinuation(Long instanceId) {
        // 异步模式专用：未实现续跑触发时，下游由恢复扫描兜底补投
    }
}
