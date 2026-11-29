-- 流程发起业务幂等键：同一 business_key 仅允许创建一个流程实例，NULL 不受唯一约束限制。
ALTER TABLE process_instance
    ADD COLUMN IF NOT EXISTS business_key VARCHAR(128) NULL COMMENT '客户端传入的唯一业务幂等键（同业务单防重复发起）' AFTER started_by;

ALTER TABLE process_instance
    ADD UNIQUE INDEX IF NOT EXISTS uk_instance_business_key (business_key);
