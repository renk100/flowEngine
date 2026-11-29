-- 将 pending_change 从 MySQL 自增 LSN 改为本地 WAL 分配的 Snowflake LSN。
-- 已有历史 ID 保留不变；后续写入必须显式提供 id。
ALTER TABLE pending_change MODIFY COLUMN id BIGINT NOT NULL COMMENT '本地 WAL 分配的 Snowflake LSN，MySQL 仅保存镜像';
