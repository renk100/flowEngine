/** 模块说明：定义终止节点执行器 (EndNodeExecutor)。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.common.enums.NodeStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 终止节点执行器。
 *
 * 依赖说明：
 * - 终止节点不产生任务也不发出跳转信号。
 * - 通过 NodeStatusChange 标记节点进入终态，Kernel 据此结束 Token。
 */
public class EndNodeExecutor implements NodeExecutor {
    private static final Logger log = LoggerFactory.getLogger(EndNodeExecutor.class);

    private final NodeStatus terminalStatus;

    /** 方法说明：创建默认终态为 APPROVED 的终止节点执行器，表示流程正常完成。 */
    public EndNodeExecutor() {
        this(NodeStatus.APPROVED);
    }

    /** 方法说明：注入指定终态，创建终止节点执行器。 */
    public EndNodeExecutor(NodeStatus terminalStatus) {
        if (terminalStatus == null) {
            throw new IllegalArgumentException("terminalStatus is required");
        }
        this.terminalStatus = terminalStatus;
    }

    /** 方法说明：执行终止节点，标记节点终态并返回 NONE 信号结束 Token。
     *  核心逻辑：
     *  - end 节点是流程终点：不建任务、不发任何流转信号，只把"当前节点置为终态"写进 ChangeSet。
     *  - NodeStatusChange(PENDING→terminalStatus) 让 Kernel/实例终态判定能识别"这条链路走完了"。
     *  - 返回 NONE 信号 → shouldAutoFollow=false，调度循环停止；实例是否整体终态由
     *    Kernel 的 allBranchesCompleted 判定（全部 Token 无 ACTIVE/WAITING 才 COMPLETED）。 */
    @Override
    public NodeExecutionResult execute(NodeExecutionCommand command) {
        String currentNodeKey = command.token().currentNodeKey();
        log.debug("EndNode 终止节点执行 nodeKey={} instanceId={} terminalStatus={}",
                currentNodeKey, command.nodeState().getInstanceId(), terminalStatus);

        // ① 构造骨架 ChangeSet 并标记当前节点终态：node_aggregate 从 PENDING → APPROVED/REJECTED
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(command.nodeState().getInstanceId());
        changeSet.setNodeId(command.nodeState().getNodeId());
        changeSet.setNodeStatusChange(new NodeStatusChange(
                NodeStatus.PENDING,
                terminalStatus,
                command.nodeState().getVersion(),
                command.nodeState().getNodeDefKey(), command.nodeState().getNodeId()));
        // ② NONE 信号：无后续流转，Token 停在 end，等待实例级终态判定
        return new NodeExecutionResult(changeSet, List.of(KernelSignal.none()));
    }
}
