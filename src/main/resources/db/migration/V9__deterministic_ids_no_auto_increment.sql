-- 去除仅剩的两处 AUTO_INCREMENT：
-- dead_letter.id 改为 pending_change_id（WAL LSN）确定性主键（幂等，重放不重复）；
-- scheduled_job.id 生产路径始终显式写入 LSN 派生的确定性 ID，列不再依赖自增。
-- 两类表均显式提供主键值，AUTO_INCREMENT 不产生任何分配，去掉可消除自增锁与计数器维护。
ALTER TABLE dead_letter MODIFY id BIGINT NOT NULL COMMENT '死信记录 ID = pending_change_id(WAL LSN)';
ALTER TABLE scheduled_job MODIFY id BIGINT NOT NULL COMMENT '调度任务 ID，按 ChangeSet LSN 确定性生成';
