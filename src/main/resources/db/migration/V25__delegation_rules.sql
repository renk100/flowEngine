-- 企业委托规则：tenant_id 从首版即为必填，防止未来多租户接入后出现全局代理规则。
CREATE TABLE IF NOT EXISTS delegation_rule (
    id BIGINT NOT NULL,
    tenant_id VARCHAR(64) NOT NULL,
    principal_user_id BIGINT NOT NULL,
    delegate_user_id BIGINT NOT NULL,
    process_def_id BIGINT NULL,
    actions VARCHAR(512) NOT NULL DEFAULT '' COMMENT '逗号分隔 ActionType；空字符串表示所有人工动作',
    enabled TINYINT NOT NULL DEFAULT 1,
    valid_from DATETIME NOT NULL,
    valid_to DATETIME NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_delegation_delegate_active (tenant_id, delegate_user_id, enabled, valid_from, valid_to),
    KEY idx_delegation_principal (tenant_id, principal_user_id),
    CONSTRAINT chk_delegation_not_self CHECK (principal_user_id <> delegate_user_id),
    CONSTRAINT chk_delegation_window CHECK (valid_to IS NULL OR valid_to >= valid_from)
) COMMENT='流程任务单跳委托规则';
