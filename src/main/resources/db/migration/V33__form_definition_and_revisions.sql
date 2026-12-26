-- B3: 表单定义（版本化、发布后不可变）、表单数据不可变修订（STAGED/COMMITTED）与当前修订指针。
-- 约定：大体积表单数据不进入 WAL，WAL 仅携带 FormRevisionChange.revisionId；
--       孤儿 STAGED 修订通过 created_at + claimed_at 租约回收。

CREATE TABLE IF NOT EXISTS form_definition (
    id BIGINT NOT NULL PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL DEFAULT 'legacy',
    form_key VARCHAR(128) NOT NULL,
    name VARCHAR(255) NOT NULL,
    version INT NOT NULL,
    status TINYINT NOT NULL DEFAULT 0 COMMENT '0=DRAFT, 1=PUBLISHED, 2=ARCHIVED',
    schema_json MEDIUMTEXT NOT NULL,
    description VARCHAR(512) NULL,
    created_by BIGINT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_form_def_tenant_key_ver (tenant_id, form_key, version),
    KEY idx_form_def_tenant_key_status (tenant_id, form_key, status, version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS form_data (
    revision_id BIGINT NOT NULL PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL DEFAULT 'legacy',
    instance_id BIGINT NOT NULL,
    form_key VARCHAR(128) NOT NULL,
    form_version INT NOT NULL,
    base_revision_id BIGINT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'STAGED' COMMENT 'STAGED / COMMITTED / ABORTED',
    data_json MEDIUMTEXT NOT NULL,
    changed_fields_json TEXT NULL,
    task_id BIGINT NULL,
    node_def_key VARCHAR(128) NULL,
    created_by BIGINT NULL,
    claimed_at DATETIME(3) NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    committed_at DATETIME(3) NULL,
    KEY idx_form_data_instance (tenant_id, instance_id, revision_id),
    KEY idx_form_data_staged_cleanup (status, created_at, claimed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS form_data_head (
    instance_id BIGINT NOT NULL PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL DEFAULT 'legacy',
    form_key VARCHAR(128) NOT NULL,
    form_version INT NOT NULL,
    current_revision_id BIGINT NOT NULL,
    updated_lsn BIGINT NOT NULL DEFAULT 0,
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    KEY idx_form_head_tenant_form (tenant_id, form_key, form_version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
