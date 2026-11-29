/** 模块说明：定义子流程启动意图，由 SubProcessNodeExecutor 写入 ChangeSet。 */
package com.workflow.changeset;

/**
 * 子流程启动意图：节点执行器（保持纯净）只声明"本节点需要以独立实例模式启动子流程"，
 * 并记录触发该子流程节点的那条分支 {@code tokenId}，确保并行分支环境下挂起与父子关系
 * 精准绑定到该分支 Token，而非误挂其他并行分支；实际目标 key 解析、子实例 ID 生成与
 * 实例启动由 SubProcessCoordinator 在 ChangeSet 持久化前后完成。
 */
public record SubProcessLaunchChange(String nodeDefKey, int chainDepth, Long tokenId) {

    /** 兼容旧 2 参构造：未指定 tokenId 时由协调器按 nodeDefKey 回退匹配。 */
    public SubProcessLaunchChange(String nodeDefKey, int chainDepth) {
        this(nodeDefKey, chainDepth, null);
    }

    /** 方法说明：校验启动意图字段。 */
    public SubProcessLaunchChange {
        if (nodeDefKey == null || nodeDefKey.isBlank()) {
            throw new IllegalArgumentException("nodeDefKey is required");
        }
        if (chainDepth < 0) {
            throw new IllegalArgumentException("chainDepth cannot be negative");
        }
    }
}