/** 模块说明：定义流程节点之间的连线（Edge）编译产物。 */
package com.workflow.definition.model;

import com.workflow.common.enums.EdgeTrigger;

/**
 * 编译后的流程连线，统一描述"节点之间怎么连、何时走"。
 *
 * <p>四要素（源节点由所属节点的 key 表达，此处只存目标与条件）：</p>
 * <ul>
 *   <li>{@code targetNodeKey}：目标节点 key（必填）；</li>
 *   <li>{@code trigger}：触发词（可选，仅 {@link EdgeTrigger#REJECT}）；</li>
 *   <li>{@code condition}：变量条件 IR（可选，运行时求值）。</li>
 * </ul>
 *
 * <p>判定规则：</p>
 * <ul>
 *   <li>{@code trigger==null && condition==null} = 无条件线，节点正常完成即走，多条即扇出；</li>
 *   <li>{@code trigger==REJECT} = 驳回线，仅审批驳回时走；</li>
 *   <li>{@code condition!=null} = 条件线，运行时对变量帧求值决定是否走。</li>
 * </ul>
 */
public record Edge(
        String targetNodeKey,
        EdgeTrigger trigger,
        ExpressionIR condition) {

    /** 方法说明：校验目标非空，保证连线不可变且结构完整。 */
    public Edge {
        if (targetNodeKey == null || targetNodeKey.isBlank()) {
            throw new IllegalArgumentException("edge targetNodeKey is required");
        }
    }

    /** 方法说明：是否无条件线（无触发词且无变量条件）。 */
    public boolean isUnconditional() {
        return trigger == null && condition == null;
    }

    /** 方法说明：是否驳回线。 */
    public boolean isReject() {
        return trigger == EdgeTrigger.REJECT;
    }

    /** 方法说明：是否条件线（带变量条件谓词）。 */
    public boolean isConditional() {
        return condition != null;
    }
}
