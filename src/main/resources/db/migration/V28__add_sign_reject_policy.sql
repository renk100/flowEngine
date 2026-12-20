-- 加签拒绝处置与最终决定任务：默认 TERMINATE 保持历史拒绝即结束语义。
ALTER TABLE task_relation
    ADD COLUMN IF NOT EXISTS reject_policy VARCHAR(24) NOT NULL DEFAULT 'TERMINATE'
    COMMENT 'TERMINATE/HANDOFF_TO_ADDER';

ALTER TABLE task_relation
    ADD COLUMN IF NOT EXISTS decision_assignee_id BIGINT NULL
    COMMENT '最终决定任务处理人，等于原加签人';
