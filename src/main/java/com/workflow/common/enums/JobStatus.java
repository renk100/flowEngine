/** 模块说明：流程引擎源码文件 JobStatus.java。 */
package com.workflow.common.enums;

/** scheduled_job 的持久化状态编码；code 必须与数据库状态值保持一致。 */
public enum JobStatus {
    PENDING(0),
    RUNNING(1),
    DONE(2),
    RETRY_WAIT(3),
    ABANDONED(4);

    public final int code;

    /** 方法说明：绑定持久化状态编码。 */
    JobStatus(int code) {
        this.code = code;
    }
}
