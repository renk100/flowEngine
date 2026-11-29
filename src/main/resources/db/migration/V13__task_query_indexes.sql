-- 待办/全量任务查询的覆盖索引与键集分页支撑：
-- 原 ORDER BY created_at DESC, id DESC 无法命中 (assignee_id, status, created_at) 的排序尾部
-- （缺 id 列）且 COUNT/深翻页随历史数据量退化；Snowflake ID 时间单调，
-- 改为 ORDER BY id DESC + 覆盖索引后，LIMIT 查询可索引反向扫描提前终止。
ALTER TABLE task_instance
    ADD INDEX IF NOT EXISTS idx_task_assignee_status_id (assignee_id, status, id),
    ADD INDEX IF NOT EXISTS idx_task_status_id (status, id);
