/** 模块说明：定义多人审批节点动态指派弹窗触发时机枚举。 */
package com.workflow.common.enums;

/** 多人节点（会签/比例签）上的指派触发时机策略。 */
public enum DesignationTriggerMode {
    /** 仅在最后一个完成节点的审批人通过时弹窗并校验必填。 */
    LAST_APPROVER_ONLY,
    /** 每个审批人通过时均弹窗且可修改，以最新一次指派为准。 */
    EVERY_APPROVER
}
