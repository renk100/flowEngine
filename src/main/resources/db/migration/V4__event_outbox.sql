-- 可靠事件 Outbox：生命周期事件和批量任务通知与业务 ChangeSet 同事务落库。
CREATE TABLE IF NOT EXISTS event_outbox (
    id BIGINT NOT NULL COMMENT '事件 ID，按 ChangeSet LSN 确定性生成',
    instance_id BIGINT NOT NULL COMMENT '流程实例 ID',
    node_id BIGINT NULL COMMENT '节点 ID，实例级事件可为空',
    event_type VARCHAR(64) NOT NULL COMMENT '事件类型，任务批量创建使用一条事件',
    subject_ids JSON NOT NULL COMMENT '事件涉及的任务或 Execution ID 数组',
    payload JSON NOT NULL COMMENT '事件业务载荷',
    trigger_lsn BIGINT NOT NULL COMMENT '触发事件的 WAL LSN',
    status TINYINT NOT NULL DEFAULT 0 COMMENT '0 PENDING，1 SENT，2 FAILED',
    created_at DATETIME NOT NULL COMMENT '事件创建时间',
    PRIMARY KEY (id),
    KEY idx_event_pending (status, created_at, id),
    KEY idx_event_instance (instance_id, created_at, id),
    KEY idx_event_type (event_type, status, created_at)
) ENGINE=InnoDB COMMENT='可靠事件 Outbox，外部通知的批量投递边界';
