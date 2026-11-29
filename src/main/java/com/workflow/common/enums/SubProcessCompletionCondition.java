/** 模块说明：定义父流程恢复的子流程完成条件枚举。 */
package com.workflow.common.enums;

/** 子流程节点等待 N 个子流程实例的完成条件，默认 ALL（全部完成才继续）。 */
public enum SubProcessCompletionCondition {
    /** 全部子流程实例达到终态且按异常策略计入完成后，父流程才恢复。 */
    ALL,
    /** 任意一个子流程实例完成后父流程即恢复，其余子流程继续运行。 */
    ANY,
    /** 至少 requiredCount 个子流程实例完成后父流程即恢复。 */
    M_OF_N
}