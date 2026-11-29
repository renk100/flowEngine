/** 模块说明：流程引擎源码文件 Planner.java。 */
package com.workflow.runtime.planner;

import com.workflow.api.dto.Command;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.runtime.action.PlannedAction;
import com.workflow.runtime.state.NodeState;

import java.util.List;

/**
 * Converts a serial command batch into planned actions.
 */
public interface Planner {
    /** 方法说明：按签核策略将命令批次转换为有序计划动作。 */
    List<PlannedAction> plan(NodeState state, List<Command> batch, ExecutionGraphNode nodeDef,
                      CompiledDefinition compiledDefinition);
}