/** 模块说明：定义人工任务超时后的业务动作。 */
package com.workflow.common.enums;

/** 超时动作；NOTIFY 只产生通知事件，不改变任务和流程状态。 */
public enum TimeoutAction {
    AUTO_APPROVE,
    AUTO_REJECT,
    NOTIFY
}
