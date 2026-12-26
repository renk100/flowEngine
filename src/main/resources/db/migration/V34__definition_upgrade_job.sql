-- B5: 流程定义版本升级迁移任务表（支持 job_key 幂等与 claimed_at 崩溃租约回收）
CREATE TABLE IF NOT EXISTS definition_upgrade_job (
    id                 BIGINT       NOT NULL PRIMARY KEY,
    tenant_id          VARCHAR(64)  NOT NULL DEFAULT 'legacy',
    job_key            VARCHAR(128) NOT NULL,
    source_def_id      BIGINT       NOT NULL,
    source_version     INT          NOT NULL,
    target_def_id      BIGINT       NOT NULL,
    target_version     INT          NOT NULL,
    dry_run            TINYINT      NOT NULL DEFAULT 0,
    status             VARCHAR(32)  NOT NULL,
    total_count        INT          NOT NULL DEFAULT 0,
    succeeded_count    INT          NOT NULL DEFAULT 0,
    failed_count       INT          NOT NULL DEFAULT 0,
    incompatible_count INT          NOT NULL DEFAULT 0,
    results_json       MEDIUMTEXT   NULL,
    operator_id        BIGINT       NULL,
    claimed_at         DATETIME(3)  NULL,
    created_at         DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    finished_at        DATETIME(3)  NULL,
    UNIQUE KEY uk_upgrade_job_tenant_key (tenant_id, job_key),
    KEY idx_upgrade_job_target (tenant_id, target_def_id, created_at),
    KEY idx_upgrade_job_lease (status, claimed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 幂等补齐实例待补充升级变量列表（V32 已声明时安全跳过）
ALTER TABLE process_instance ADD COLUMN IF NOT EXISTS pending_backfill_vars TEXT NULL;
