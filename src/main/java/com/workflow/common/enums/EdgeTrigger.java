/** 模块说明：定义流程连线（Edge）的触发词枚举，与持久化节点状态 NodeStatus 彻底解耦。 */
package com.workflow.common.enums;

/**
 * 连线触发词枚举。
 *
 * <p>一条线（Edge）通过触发词或条件谓词决定何时被选中：</p>
 * <ul>
 *   <li>无触发词、无条件 = <b>无条件线</b>，节点正常完成（PASS）即走；多条即扇出（fork）；</li>
 *   <li>{@link #REJECT} = <b>驳回线</b>，仅审批节点驳回时走；</li>
 *   <li>带条件表达式 = <b>条件线</b>，运行时对变量帧求值后决定。</li>
 * </ul>
 *
 * <p>为什么独立于 NodeStatus：NodeStatus 是落库用的持久化状态（PENDING/APPROVED/REJECTED/
 * JUMPED/VOIDED），其中 PENDING/VOIDED 语义上永远不该出现在连线里，用它当触发词导致闭包过大、
 * 且衍生出 JUMPED/APPROVED 双写法补丁。本枚举只保留真正需要的触发语义。</p>
 */
public enum EdgeTrigger {
    /** 驳回触发：仅审批节点驳回（REJECT）时走。 */
    REJECT
}
