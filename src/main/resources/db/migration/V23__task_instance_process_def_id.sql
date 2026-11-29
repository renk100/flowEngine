-- 任务表冗余所属流程定义 ID 与排序复合索引（兼容 MySQL 8.0 与 MariaDB 10.11）：
-- 消除 GET /api/v1/tasks?processDefId=... 跨表 JOIN process_instance 触发的临时表与 filesort。
SET @col_exists := (
    SELECT COUNT(1) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'task_instance' AND COLUMN_NAME = 'process_def_id'
);
SET @add_col_sql := IF(@col_exists = 0,
    'ALTER TABLE task_instance ADD COLUMN process_def_id BIGINT NULL COMMENT ''冗余所属流程定义 ID（消除按流程查任务的 JOIN 与 filesort）''',
    'DO 0');
PREPARE stmt_add_col FROM @add_col_sql;
EXECUTE stmt_add_col;
DEALLOCATE PREPARE stmt_add_col;

-- 先按 process_instance 一次性回填存量任务的 process_def_id，再建立索引减少索引维护开销。
UPDATE task_instance t
INNER JOIN process_instance p ON p.id = t.instance_id
SET t.process_def_id = p.process_def_id
WHERE t.process_def_id IS NULL;

SET @idx_def_exists := (
    SELECT COUNT(1) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'task_instance' AND INDEX_NAME = 'idx_task_def_id'
);
SET @add_idx_def_sql := IF(@idx_def_exists = 0,
    'ALTER TABLE task_instance ADD INDEX idx_task_def_id (process_def_id, id)',
    'DO 0');
PREPARE stmt_add_idx_def FROM @add_idx_def_sql;
EXECUTE stmt_add_idx_def;
DEALLOCATE PREPARE stmt_add_idx_def;

SET @idx_def_status_exists := (
    SELECT COUNT(1) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'task_instance' AND INDEX_NAME = 'idx_task_def_status_id'
);
SET @add_idx_def_status_sql := IF(@idx_def_status_exists = 0,
    'ALTER TABLE task_instance ADD INDEX idx_task_def_status_id (process_def_id, status, id)',
    'DO 0');
PREPARE stmt_add_idx_def_status FROM @add_idx_def_status_sql;
EXECUTE stmt_add_idx_def_status;
DEALLOCATE PREPARE stmt_add_idx_def_status;
