/** 模块说明：流程引擎源码文件 StrategyResult.java。 */
package com.workflow.runtime.planner;

import com.workflow.common.enums.NodeStatus;

import java.util.ArrayList;
import java.util.List;

/**
 * Result of evaluating a sign strategy against one serial command batch.
 */
public record StrategyResult(
        boolean terminated,
        NodeStatus terminalStatus,
        List<Long> lateIneffectiveTaskIds) {

    /** 方法说明：复制迟到任务 ID 列表为不可变集合。 */
    public StrategyResult {
        lateIneffectiveTaskIds = List.copyOf(lateIneffectiveTaskIds);
    }

/** 方法说明：创建表示节点仍需等待后续命令的策略结果。 */
    public static StrategyResult pending() {
        return new StrategyResult(false, null, List.of());
    }

/** 方法说明：创建表示节点进入终态的策略结果，并记录迟到任务。 */
public static StrategyResult terminate(NodeStatus status) {
        return new StrategyResult(true, status, List.of());
    }

/** 方法说明：创建表示节点进入终态的策略结果，并记录迟到任务。 */
public static StrategyResult terminate(NodeStatus status, List<Long> lateIneffectiveTaskIds) {
        return new StrategyResult(true, status, new ArrayList<>(lateIneffectiveTaskIds));
    }
}
