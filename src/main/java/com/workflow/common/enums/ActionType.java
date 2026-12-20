/** 模块说明：流程引擎源码文件 ActionType.java。 */
package com.workflow.common.enums;

/** 外部 API、定时任务和内部路由统一使用的命令动作。 */
public enum ActionType {
    APPROVE,
    REJECT,
    TRANSFER,
    ADD_SIGN,
    REJECT_TO_NODE,
    JUMP_TO_NODE,
    TIMEOUT_TRIGGER,
    AUTO_ACTIVATE,
    WITHDRAW,
    /** 退回至开始节点后，发起人重新提交以继续流转（可携带更新后的流程变量）。 */
    RESUBMIT,
    /** 任务/动作级撤回（取回）：仅当下游尚未产生后续动作时可逆回退（含子流程回滚/复活）。 */
    RECALL,
    /** 内部命令：子流程实例完成后回调父流程，由事件监听器提交。 */
    SUB_PROCESS_RESUME
}
