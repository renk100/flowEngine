-- B1: 用户端个人工作台——任务已读/未读状态表、实例摘要标题列与查询索引。
-- 说明：task_read_state 按 (tenant_id, user_id, task_id) 隔离，委托双发时原审批人与代理人已读状态互不干扰；
--       该表直接写库不进 WAL（用户已确认）。

CREATE TABLE IF NOT EXISTS task_read_state (
    tenant_id VARCHAR(64) NOT NULL DEFAULT 'legacy',
    user_id BIGINT NOT NULL,
    task_id BIGINT NOT NULL,
    read_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (tenant_id, user_id, task_id),
    KEY idx_task_read_task (tenant_id, task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

ALTER TABLE process_instance ADD COLUMN IF NOT EXISTS summary_title VARCHAR(255) NULL COMMENT '轻量实例摘要标题（titleTemplate渲染结果，列表免读form_data）';
ALTER TABLE process_instance ADD COLUMN IF NOT EXISTS pending_backfill_vars TEXT NULL COMMENT '流程升级后仍缺失待补录的变量列表JSON';
ALTER TABLE process_instance ADD INDEX IF NOT EXISTS idx_instance_tenant_starter_id (tenant_id, started_by, id);
ALTER TABLE task_instance ADD INDEX IF NOT EXISTS idx_task_tenant_assignee_status_id (tenant_id, assignee_id, status, id);
