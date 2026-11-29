/** 模块说明：流程引擎源码文件 CountersignStrategy.java。 */
package com.workflow.runtime.planner.strategy;

import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.TaskStatus;
import com.workflow.runtime.planner.StrategyResult;
import com.workflow.runtime.state.NodeState;

import java.util.List;

/**
 * Countersign dependency rule: any reject short-circuits the node as rejected.
 */
public class CountersignStrategy implements SignStrategy {

    @Override
/** 方法说明：根据当前节点状态和命令批次计算签核终态及迟到任务。 */
    public StrategyResult evaluate(NodeState state, List<Command> batch) {
        for (int i = 0; i < batch.size(); i++) {
            Command command = batch.get(i);
            if (command.getAction() == ActionType.REJECT) {
                state.setStatus(command.getTaskId(), TaskStatus.REJECTED);
                // 加签任务未完成时禁止以单一驳回提前结束节点，需等待加签人处理完毕。
                if (!state.hasPendingAddSignTask()) {
                    return StrategyResult.terminate(NodeStatus.REJECTED, lateTaskIds(batch, i + 1));
                }
            }
            if (command.getAction() == ActionType.APPROVE) {
                state.setStatus(command.getTaskId(), TaskStatus.APPROVED);
            }
        }
        return state.allDone() ? StrategyResult.terminate(NodeStatus.APPROVED) : StrategyResult.pending();
    }

/** 方法说明：收集终态命令之后到达、因此不再生效的任务编号。 */
    private static List<Long> lateTaskIds(List<Command> batch, int start) {
        return batch.subList(start, batch.size()).stream().map(Command::getTaskId).toList();
    }
}
