/** 模块说明：流程引擎源码文件 JobHandler.java。 */
package com.workflow.job;

import com.workflow.persistence.entity.ScheduledJobEntity;

/**
 * Handles one durable scheduled job without owning polling state.
 */
@FunctionalInterface
public interface JobHandler {
    /** 方法说明：定义后台任务处理器的执行契约。 */
    JobResult execute(ScheduledJobEntity job);
}
