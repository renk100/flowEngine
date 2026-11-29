/** 模块说明：流程引擎源码文件 JobResult.java。 */
package com.workflow.job;

/**
 * Handler result consumed by scheduler retry policy.
 */
public final class JobResult {
    private final boolean success;

/** 方法说明：初始化 `JobResult`，保存组件运行所需的依赖和初始状态。 */
    private JobResult(boolean success) {
        this.success = success;
    }

/** 方法说明：创建表示任务执行成功的结果对象。 */
public static JobResult success() {
        return new JobResult(true);
    }

/** 方法说明：创建表示任务执行失败的结果对象。 */
public static JobResult failure() {
        return new JobResult(false);
    }

/** 方法说明：判断任务处理结果是否成功。 */
public boolean isSuccess() {
        return success;
    }
}
