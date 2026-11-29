/** 模块说明：流程引擎源码文件 PlannedActionApplier.java。 */
package com.workflow.runtime.applier;

import com.workflow.changeset.ChangeSet;
import com.workflow.runtime.action.PlannedAction;
import com.workflow.runtime.state.NodeState;

import java.util.List;

/**
 * Applies planned actions to state and returns the durable mutation envelope.
 */
public interface PlannedActionApplier {
    /** 方法说明：定义将计划动作应用到节点状态并生成变更集的接口契约。 */
    ChangeSet execute(NodeState state, List<PlannedAction> plannedActions);
}
