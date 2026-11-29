/** 模块说明：定义子流程实例异常终止时父流程的处理策略枚举。 */
package com.workflow.common.enums;

/** 子流程异常终止（TERMINATED / FAILED）时父流程节点的处理策略，默认 WAIT。 */
public enum SubProcessErrorPolicy {
    /** 异常终止的子流程不计入完成个数，父流程持续挂起等待（可人工干预或监控告警）。 */
    WAIT,
    /** 异常终止视为"已结束"，计入完成个数，父流程按完成条件正常恢复。 */
    CONTINUE,
    /** 任一子流程异常终止时父流程整体终止（实例置 TERMINATED）。 */
    TERMINATE_PARENT
}