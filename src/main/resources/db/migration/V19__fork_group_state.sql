-- 网关 fork 组汇聚配额：支撑进程重启后 Join 按“实际派生分支数”继续汇聚。
-- 该表只保存“在途”fork 组：
--   1) Join 收敛完成时随 ChangeSet 立即删除；
--   2) 终态/不存在实例的残留由启动恢复按 workflow.fork-group-retention-days 清理；
--   3) RUNNING 实例无论等待多久都不清理，避免误删长时间审批中的并行汇聚。
CREATE TABLE IF NOT EXISTS fork_group_state (
    fork_token_id BIGINT NOT NULL COMMENT '网关 fork 父 Token ID，全局唯一，子分支通过 parent_token_id 反查',
    instance_id BIGINT NOT NULL COMMENT '所属流程实例 ID，用于按实例关联终态清理',
    expected_count INT NOT NULL COMMENT 'fork 时实际派生的分支数（只含条件命中的出线，替代编译期静态入边数）',
    dropped_count INT NOT NULL DEFAULT 0 COMMENT 'DROP_TERMINATED 模式下已剔除的终止分支数（REJECTED/JUMPED/VOIDED）',
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT 'fork 组创建时间',
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '最近更新时间，供终态实例残留清理',
    PRIMARY KEY (fork_token_id),
    KEY idx_fork_group_instance (instance_id),
    KEY idx_fork_group_updated (updated_at)
) ENGINE=InnoDB COMMENT='网关 fork 组汇聚配额，支撑重启后 Join 动态计数恢复；汇聚完成即删除，仅保留在途数据';
