/** 模块说明：流程引擎源码文件 ApprovalPlanner.java。 */
package com.workflow.runtime.planner;

import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.runtime.action.PlannedAction;
import com.workflow.runtime.node.RouteTableReader;
import com.workflow.runtime.planner.strategy.PercentageSignStrategy;
import com.workflow.runtime.planner.strategy.SignStrategy;
import com.workflow.runtime.state.NodeState;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 审批 Planner 只执行 CPU 内存计算，禁止访问数据库或外部系统。 */
public class ApprovalPlanner implements Planner {
    private static final Logger log = LoggerFactory.getLogger(ApprovalPlanner.class);
    private final Map<SignStrategyType, SignStrategy> strategyRegistry;

/** 方法说明：初始化签核策略集合，准备将命令批次转换为计划动作。 */
    public ApprovalPlanner(Map<SignStrategyType, SignStrategy> strategyRegistry) {
        this.strategyRegistry = Map.copyOf(strategyRegistry);
    }

    @Override
/** 方法说明：按签核策略将命令批次转换为有序计划动作。 */
    public List<PlannedAction> plan(NodeState state, List<Command> batch, ExecutionGraphNode nodeDef,
                                     CompiledDefinition compiledDefinition) {
        // 先验证动作语义，再交给签核策略读取 taskId/节点状态。
        // 否则 ADD_SIGN 等由上层专用通道处理的动作会以空 taskId 进入策略，
        // 产生“任务不属于节点”的 IllegalStateException，掩盖真实的调用参数错误。
        for (Command command : batch) {
            if (command.getAction() != ActionType.APPROVE && command.getAction() != ActionType.REJECT) {
                throw new IllegalArgumentException(
                        "Approval action does not apply to the current node state: " + command.getAction());
            }
        }
        SignStrategy strategy = strategyFor(nodeDef);
        StrategyResult result = strategy.evaluate(state.copy(), batch);
        List<PlannedAction> plannedActions = new ArrayList<>();

        // 逐条把审批/驳回命令折算为任务完成或迟到作废计划动作
        for (Command command : batch) {
            // 策略判定为迟到的任务保持不改写审批结果，仅标记作废
            if (result.lateIneffectiveTaskIds().contains(command.getTaskId())) {
                plannedActions.add(PlannedAction.markTaskLateVoid(command.getTaskId()));
            } else if (command.getAction() == ActionType.APPROVE) {
                plannedActions.add(PlannedAction.markTaskDone(command.getTaskId(), TaskStatus.APPROVED));
            } else if (command.getAction() == ActionType.REJECT) {
                plannedActions.add(PlannedAction.markTaskDone(command.getTaskId(), TaskStatus.REJECTED));
            }
        }
        // 节点达到终态时追加节点终态与后续激活动作（驳回走驳回线，通过沿全部无条件线扇出）
        if (result.terminated()) {
            plannedActions.add(PlannedAction.terminateNode(result.terminalStatus()));
            if (compiledDefinition != null) {
                if (result.terminalStatus() == NodeStatus.REJECTED) {
                    String target = RouteTableReader.rejectTarget(nodeDef.nodeDefKey(), compiledDefinition.routeTable())
                            .orElse(null);
                    if (target != null) {
                        plannedActions.add(PlannedAction.activateTargetNode(target, nodeDef.defaultChainDepth()));
                    }
                } else {
                    // PASS：多条无条件线全走（扇出），每条线一个激活计划动作；
                    // 多个计划动作在 ApprovalNodeExecutor.signalsFrom 转为单个 fork 信号（真 fork 路径）
                    for (String passTarget : RouteTableReader.passTargets(
                            nodeDef.nodeDefKey(), compiledDefinition.routeTable())) {
                        plannedActions.add(PlannedAction.activateTargetNode(passTarget, nodeDef.defaultChainDepth()));
                    }
                }
            }
        }
        log.debug("Planner 决策完成 nodeId={} strategy={} terminated={} terminalStatus={} intentCount={} lateTaskCount={}",
                state.getNodeId(), nodeDef.signStrategyType(), result.terminated(), result.terminalStatus(),
                plannedActions.size(), result.lateIneffectiveTaskIds().size());
        return plannedActions;
    }

/** 方法说明：根据节点定义选择对应的签核策略实现。 */
    private SignStrategy strategyFor(ExecutionGraphNode nodeDef) {
        if (nodeDef.signStrategyType() == SignStrategyType.PERCENTAGE) {
            return new PercentageSignStrategy(nodeDef.percentageThreshold());
        }
        SignStrategy strategy = strategyRegistry.get(nodeDef.signStrategyType());
        if (strategy == null) {
            throw new IllegalStateException("No sign strategy registered: " + nodeDef.signStrategyType());
        }
        return strategy;
    }
}
