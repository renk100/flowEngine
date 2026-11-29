-- 待办查询执行计划固定：
-- MariaDB 对 `WHERE assignee_id=? AND status=? ORDER BY id DESC` 选择 index_merge + filesort
-- （实测 25 万行排序 3.2s）；补 (assignee_id, id) 支持 status 可选的 id 有序扫描，
-- 并由 SQL FORCE INDEX 固定走有序索引（LIMIT 提前终止），不依赖优化器统计稳定性。
ALTER TABLE task_instance
    ADD INDEX IF NOT EXISTS idx_task_assignee_id (assignee_id, id);
