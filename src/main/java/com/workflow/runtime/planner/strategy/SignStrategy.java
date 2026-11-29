/** 模块说明：流程引擎源码文件 SignStrategy.java。 */
package com.workflow.runtime.planner.strategy;

import com.workflow.api.dto.Command;
import com.workflow.runtime.planner.StrategyResult;
import com.workflow.runtime.state.NodeState;

import java.util.List;

/**
 * Pure decision interface; implementations must not perform I/O.
 */
public interface SignStrategy {
    /** 方法说明：根据当前节点状态和命令批次计算签核终态及迟到任务。 */
    StrategyResult evaluate(NodeState state, List<Command> batch);
}
