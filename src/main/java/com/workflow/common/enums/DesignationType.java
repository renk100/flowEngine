/** 模块说明：定义动态指派类型枚举。 */
package com.workflow.common.enums;

/** 前置审批节点对后置节点的动态指派类型。 */
public enum DesignationType {
    /** 指派后续审批节点的审批人。 */
    ASSIGNEE,
    /** 指派后续排他/包容网关要走的目标分支（优先级高于网关条件表达式）。 */
    GATEWAY_BRANCH
}
