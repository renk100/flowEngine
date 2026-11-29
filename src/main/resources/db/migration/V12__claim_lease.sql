-- 领取租约：为 scheduled_job 与 event_outbox 增加 claimed_at，
-- 支撑"节点领取后崩溃"的卡死回收（超时未完成重置重投/重调度）。
-- event_outbox 同时引入 PROCESSING(3) 状态，与 SENT(1) 严格区分。

ALTER TABLE scheduled_job
    ADD COLUMN IF NOT EXISTS claimed_at DATETIME NULL COMMENT '领取时间（RUNNING 租约起点）' AFTER next_retry_at,
    ADD INDEX IF NOT EXISTS idx_job_stale_claim (status, claimed_at, id);

ALTER TABLE event_outbox
    ADD COLUMN IF NOT EXISTS claimed_at DATETIME NULL COMMENT '领取时间（PROCESSING 租约起点）' AFTER status,
    ADD INDEX IF NOT EXISTS idx_event_stale_claim (status, claimed_at, id),
    MODIFY COLUMN status TINYINT NOT NULL DEFAULT 0 COMMENT '0 PENDING，1 SENT，2 FAILED，3 PROCESSING（已领取派发中）';
