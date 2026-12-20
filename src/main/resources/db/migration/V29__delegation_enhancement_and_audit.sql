-- 委托功能增强：支持配置原审批人是否可操作（双方均可 vs 仅代理人），并在审计表记录被代理人与命中规则 ID。
ALTER TABLE delegation_rule
    ADD COLUMN IF NOT EXISTS principal_can_act TINYINT NOT NULL DEFAULT 1 COMMENT '委托期间原审批人是否仍可处理：1=双方均可，0=仅代理人';

ALTER TABLE audit_log
    ADD COLUMN IF NOT EXISTS delegator_id BIGINT NULL COMMENT '被代理人ID（委托代办时记录原审批人）';

ALTER TABLE audit_log
    ADD COLUMN IF NOT EXISTS delegation_rule_id BIGINT NULL COMMENT '命中的委托规则ID';

CREATE INDEX IF NOT EXISTS idx_audit_delegation ON audit_log (delegation_rule_id, created_at, id);
