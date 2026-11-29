/** 模块说明：流程引擎源码文件 SignStrategyType.java。 */
package com.workflow.common.enums;

/** 审批节点完成判定算法；策略只做内存计算，不直接访问存储。 */
public enum SignStrategyType {
    COUNTERSIGN,
    OR_SIGN,
    PERCENTAGE,
    GATEWAY
}
