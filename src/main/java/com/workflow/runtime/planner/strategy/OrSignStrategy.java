/** 模块说明：流程引擎源码文件 OrSignStrategy.java。 */
package com.workflow.runtime.planner.strategy;

import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.TaskStatus;
import com.workflow.runtime.planner.StrategyResult;
import com.workflow.runtime.state.NodeState;

import java.util.List;

/**
 * Or-sign dependency rule: any approve short-circuits the node as approved.
 */
public class OrSignStrategy implements SignStrategy {

    @Override
/** 方法说明：根据当前节点状态和命令批次计算签核终态及迟到任务。 */
    public StrategyResult evaluate(NodeState state, List<Command> batch) {
        for (int i = 0; i < batch.size(); i++) {
            Command command = batch.get(i);
            if (command.getAction() == ActionType.APPROVE) {
                state.setStatus(command.getTaskId(), TaskStatus.APPROVED);
                // 存在未完成的加签任务时不得提前终态：加签人（前/后加签）必须完成后节点才结束，
                // 否则原审批人一通过就会绕过加签人直接结束，违背加签语义。
                if (!state.hasPendingAddSignTask()) {
                    return StrategyResult.terminate(NodeStatus.APPROVED, lateTaskIds(batch, i + 1));
                }
            }
            if (command.getAction() == ActionType.REJECT) {
                state.setStatus(command.getTaskId(), TaskStatus.REJECTED);
                // 前加签是原任务的前置条件，前签驳回不能由原审批人绕过。
                if (state.hasRejectedBeforeAddSignTask()) {
                    return StrategyResult.terminate(NodeStatus.REJECTED, lateTaskIds(batch, i + 1));
                }
            }
        }
        return state.allDone() ? StrategyResult.terminate(NodeStatus.REJECTED) : StrategyResult.pending();
    }

/** 方法说明：收集终态命令之后到达、因此不再生效的任务编号。 */
    private static List<Long> lateTaskIds(List<Command> batch, int start) {
        return batch.subList(start, batch.size()).stream().map(Command::getTaskId).toList();
    }
}
