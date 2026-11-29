-- 任务/动作级撤回（取回）可逆操作台账表（与业务变更随 ChangeSet 异步批量同事务落库，热路径零同步 SQL）。
-- MariaDB 10.11 / MySQL 8 兼容：主键由 Snowflake 预分配，WAL 重放 INSERT IGNORE 幂等。
CREATE TABLE IF NOT EXISTS action_recall_record (
    id BIGINT NOT NULL COMMENT '撤回记录 ID（全局唯一 Snowflake ID）',
    instance_id BIGINT NOT NULL COMMENT '所属流程实例 ID',
    task_id BIGINT NOT NULL COMMENT '源任务 ID（SUB_PROCESS_RESUME 记录对应 child_instance_id）',
    node_id BIGINT NOT NULL COMMENT '源节点聚合 ID',
    node_def_key VARCHAR(64) NOT NULL COMMENT '源节点定义 key',
    token_id BIGINT NOT NULL COMMENT '执行该动作的 Token ID',
    action VARCHAR(32) NOT NULL COMMENT 'APPROVE/REJECT/TRANSFER/ADD_SIGN/REJECT_TO_NODE/JUMP_TO_NODE/SUB_PROCESS_RESUME',
    operator_id BIGINT NOT NULL DEFAULT 0 COMMENT '原操作人 ID',
    status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE' COMMENT 'ACTIVE 可撤回，RECALLED 已撤回',
    payload_json JSON NOT NULL COMMENT '完整 ActionRecallRecord JSON 快照（任务跃迁/派生任务/变量旧值/子流程等）',
    action_lsn BIGINT NOT NULL DEFAULT 0 COMMENT '动作提交对应的 WAL LSN',
    created_at DATETIME NOT NULL COMMENT '记录创建时间',
    recalled_at DATETIME NULL COMMENT '撤回完成时间',
    PRIMARY KEY (id),
    KEY idx_recall_task_status (task_id, status, id),
    KEY idx_recall_instance_status (instance_id, status, id),
    KEY idx_recall_status_created (status, created_at),
    KEY idx_recall_created_at (created_at)
) ENGINE=InnoDB COMMENT='动作级撤回可逆快照表，供跨节点/跨子流程撤回精准校验与回滚';
