/** 模块说明：流程引擎源码文件 GatewayStrategy.java。 */
package com.workflow.runtime.planner.strategy;

import com.workflow.api.dto.Command;
import com.workflow.common.enums.NodeStatus;
import com.workflow.runtime.planner.StrategyResult;
import com.workflow.runtime.state.NodeState;

import java.util.List;

/**
 * Gateway dependency rule delegates condition evaluation to the DSL compiler.
 */
public class GatewayStrategy implements SignStrategy {
    private final GatewayConditionEvaluator evaluator;

/** 方法说明：初始化 `GatewayStrategy`，保存组件运行所需的依赖和初始状态。 */
    public GatewayStrategy(GatewayConditionEvaluator evaluator) {
        this.evaluator = evaluator;
    }

    @Override
/** 方法说明：根据当前节点状态和命令批次计算签核终态及迟到任务。 */
    public StrategyResult evaluate(NodeState state, List<Command> batch) {
        return StrategyResult.terminate(evaluator.evaluate(state) ? NodeStatus.APPROVED : NodeStatus.REJECTED);
    }
}
