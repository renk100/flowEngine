/** 模块说明：流程引擎源码文件 TaskStatus.java。 */
package com.workflow.common.enums;

/** 任务持久化状态；当前 6 个值由 NodeState 使用 3-bit 位图压缩保存。 */
public enum TaskStatus {
    PENDING(0),
    APPROVED(1),
    REJECTED(2),
    TRANSFERRED(3),
    VOIDED(4),
    TIMEOUT_HANDLED(5);

    public final int code;

    /** 方法说明：绑定持久化状态编码。 */
    TaskStatus(int code) {
        this.code = code;
    }

/** 方法说明：将持久化编码转换为对应的任务状态，未知编码直接拒绝。 */
    public static TaskStatus fromCode(int code) {
        for (TaskStatus status : values()) {
            if (status.code == code) {
                return status;
            }
        }
        throw new IllegalArgumentException("Unknown task status code=" + code);
    }
}
