-- 生产升级脚本：为已有 task_relation 表补齐加签前后位置字段。
-- schema.sql 只负责新库；已有库必须在停写/灰度窗口执行一次。
ALTER TABLE task_relation
    ADD COLUMN IF NOT EXISTS position VARCHAR(8) NOT NULL DEFAULT 'AFTER'
    COMMENT 'BEFORE/AFTER';
