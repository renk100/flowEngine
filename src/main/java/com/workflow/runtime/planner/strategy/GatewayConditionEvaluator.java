/** 模块说明：流程引擎源码文件 GatewayConditionEvaluator.java。 */
package com.workflow.runtime.planner.strategy;

import com.workflow.runtime.state.NodeState;

/**
 * Dependency boundary for JSON DSL expressions or future script engines.
 */
@FunctionalInterface
public interface GatewayConditionEvaluator {
    /** 方法说明：根据当前节点状态和命令批次计算签核终态及迟到任务。 */
    boolean evaluate(NodeState state);
}
