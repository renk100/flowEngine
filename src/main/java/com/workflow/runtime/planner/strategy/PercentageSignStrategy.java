/** 模块说明：流程引擎源码文件 PercentageSignStrategy.java。 */
package com.workflow.runtime.planner.strategy;

import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.TaskStatus;
import com.workflow.runtime.planner.StrategyResult;
import com.workflow.runtime.state.NodeState;

import java.util.ArrayList;
import java.util.List;

/**
 * Percentage dependency rule: approval ratio uses inclusive threshold matching.
 */
public class PercentageSignStrategy implements SignStrategy {
    private final double threshold;

    /** 方法说明：初始化 `PercentageSignStrategy`，保存组件运行所需的依赖和初始状态。 */
    public PercentageSignStrategy(double threshold) {
        if (threshold <= 0 || threshold > 1) {
            throw new IllegalArgumentException("threshold must be in (0, 1]");
        }
        this.threshold = threshold;
    }

    @Override
    /** 方法说明：根据当前节点状态和命令批次计算签核终态及迟到任务（分母使用互斥配对去重后的逻辑槽位数）。 */
    public StrategyResult evaluate(NodeState state, List<Command> batch) {
        List<Long> lateIds = new ArrayList<>();
        for (Command command : batch) {
            if (state.getStatus(command.getTaskId()) != TaskStatus.PENDING) {
                lateIds.add(command.getTaskId());
                continue;
            }
            if (command.getAction() == ActionType.APPROVE) {
                state.setStatus(command.getTaskId(), TaskStatus.APPROVED);
                state.voidPendingDelegationPeer(command.getTaskId());
            } else if (command.getAction() == ActionType.REJECT) {
                state.setStatus(command.getTaskId(), TaskStatus.REJECTED);
                state.voidPendingDelegationPeer(command.getTaskId());
            }
        }
        // 前加签驳回是前置条件失败，不受比例阈值影响，必须直接结束当前节点。
        if (state.hasRejectedBeforeAddSignTask()) {
            return StrategyResult.terminate(NodeStatus.REJECTED, lateIds);
        }
        double ratio = (double) state.doneCount(TaskStatus.APPROVED) / Math.max(1, state.effectiveTaskCount());
        // 与会签/或签一致：存在未完成的加签任务时不得提前终态，否则加签人会被绕过
        if (ratio >= threshold && !state.hasPendingAddSignTask()) {
            return StrategyResult.terminate(NodeStatus.APPROVED, lateIds);
        }
        return state.allDone() ? StrategyResult.terminate(NodeStatus.REJECTED, lateIds) : StrategyResult.pending();
    }
}
