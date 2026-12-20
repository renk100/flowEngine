-- 共享库共享表的最小强隔离边界：定义、实例和任务是所有外部 API 的授权根。
-- 子表只能由已授权 instance_id 的内部链路访问，避免为每张高频运行时表复制租户列和索引。

ALTER TABLE process_definition ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(64) NOT NULL DEFAULT 'legacy' COMMENT '所属租户' AFTER id;
ALTER TABLE process_instance ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(64) NOT NULL DEFAULT 'legacy' COMMENT '所属租户' AFTER id;
ALTER TABLE task_instance ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(64) NOT NULL DEFAULT 'legacy' COMMENT '所属租户（从实例写入时派生）' AFTER id;

-- 既有数据统一归属 legacy；任务以其实例为事实来源，修复可能的历史默认值。
UPDATE task_instance t INNER JOIN process_instance p ON p.id=t.instance_id SET t.tenant_id=p.tenant_id
WHERE t.tenant_id='legacy' AND p.tenant_id<>'legacy';

-- MySQL/MariaDB 均不支持通用 DROP INDEX IF EXISTS，使用 information_schema 动态执行保证滚动升级幂等。
SET @drop_definition_uk := (SELECT IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema=DATABASE() AND table_name='process_definition' AND index_name='uk_definition_key_version'),
    'ALTER TABLE process_definition DROP INDEX uk_definition_key_version', 'SELECT 1'));
PREPARE stmt FROM @drop_definition_uk; EXECUTE stmt; DEALLOCATE PREPARE stmt;
ALTER TABLE process_definition ADD UNIQUE INDEX uk_definition_tenant_key_version (tenant_id, key_name, version);

SET @drop_business_uk := (SELECT IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema=DATABASE() AND table_name='process_instance' AND index_name='uk_instance_business_key'),
    'ALTER TABLE process_instance DROP INDEX uk_instance_business_key', 'SELECT 1'));
PREPARE stmt FROM @drop_business_uk; EXECUTE stmt; DEALLOCATE PREPARE stmt;
ALTER TABLE process_instance ADD UNIQUE INDEX uk_instance_tenant_business_key (tenant_id, business_key);

ALTER TABLE process_instance ADD INDEX idx_instance_tenant_def_started (tenant_id, process_def_id, started_at, id);
ALTER TABLE task_instance ADD INDEX idx_task_tenant_assignee_status (tenant_id, assignee_id, status, created_at);
ALTER TABLE task_instance ADD INDEX idx_task_tenant_instance_status (tenant_id, instance_id, status, created_at);
