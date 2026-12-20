/** 模块说明：流程引擎源码文件 CountersignStrategy.java。 */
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
 * Countersign dependency rule: any reject short-circuits the node as rejected.
 */
public class CountersignStrategy implements SignStrategy {

    @Override
    /** 方法说明：根据当前节点状态和命令批次计算签核终态及迟到任务（兼容互斥委托配对任务）。 */
    public StrategyResult evaluate(NodeState state, List<Command> batch) {
        List<Long> lateIds = new ArrayList<>();
        for (int i = 0; i < batch.size(); i++) {
            Command command = batch.get(i);
            // 同批次内若配对的互斥委托任务已先处理完毕，当前任务视为迟到失效，禁止重复计票
            if (state.getStatus(command.getTaskId()) != TaskStatus.PENDING) {
                lateIds.add(command.getTaskId());
                continue;
            }
            if (command.getAction() == ActionType.REJECT) {
                state.setStatus(command.getTaskId(), TaskStatus.REJECTED);
                state.voidPendingDelegationPeer(command.getTaskId());
                // 加签任务未完成时禁止以单一驳回提前结束节点，需等待加签人处理完毕。
                if (!state.hasPendingAddSignTask()) {
                    lateIds.addAll(lateTaskIds(batch, i + 1));
                    return StrategyResult.terminate(NodeStatus.REJECTED, lateIds);
                }
            }
            if (command.getAction() == ActionType.APPROVE) {
                state.setStatus(command.getTaskId(), TaskStatus.APPROVED);
                state.voidPendingDelegationPeer(command.getTaskId());
            }
        }
        return state.allDone() ? StrategyResult.terminate(NodeStatus.APPROVED, lateIds) : StrategyResult.pending();
    }

    /** 方法说明：收集终态命令之后到达、因此不再生效的任务编号。 */
    private static List<Long> lateTaskIds(List<Command> batch, int start) {
        return batch.subList(start, batch.size()).stream().map(Command::getTaskId).toList();
    }
}
