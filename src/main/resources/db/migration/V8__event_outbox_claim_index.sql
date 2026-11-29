-- 事件领取查询：WHERE status=0 AND created_at<=now ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED。
-- 原 idx_event_pending(status, created_at, id) 无法满足 ORDER BY id，触发 filesort，
-- 实测在 60 万行积压下每次领取约 7 秒并长期持有 FOR UPDATE 锁，拖慢业务事务。
-- 新增 (status, id) 索引：领取按索引顺序扫描，无需排序，只触碰目标行。
ALTER TABLE event_outbox ADD INDEX IF NOT EXISTS idx_event_claim (status, id);