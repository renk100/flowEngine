-- 异步流转激活意图表：决策单元同批落库，异步驱动按段续跑，恢复扫描补投。
CREATE TABLE IF NOT EXISTS activation_intent (
    id BIGINT NOT NULL COMMENT '意图 ID，按 ChangeSet LSN 确定性生成，重放幂等',
    instance_id BIGINT NOT NULL COMMENT '流程实例 ID',
    execution_id BIGINT NOT NULL COMMENT '需要继续推进的 Execution Token ID',
    node_key VARCHAR(64) NOT NULL COMMENT '待激活/续跑的节点 key（Token 当前所在节点）',
    budget INT NOT NULL DEFAULT 16 COMMENT '该自动段允许的最大链深',
    status TINYINT NOT NULL DEFAULT 0 COMMENT '0 PENDING，1 PROCESSING，2 DONE，3 ERROR，4 FAILED',
    attempt_count INT NOT NULL DEFAULT 0 COMMENT '处理尝试次数（含失败重试）',
    last_error VARCHAR(1024) NULL COMMENT '最近一次处理失败的异常信息',
    next_retry_at DATETIME NULL COMMENT '下一次允许重试的时间（ERROR 状态退避用）',
    created_at DATETIME NOT NULL COMMENT '意图创建时间（决策单元落库时间）',
    updated_at DATETIME NOT NULL COMMENT '最近更新时间',
    PRIMARY KEY (id),
    KEY idx_intent_instance (instance_id, status, id),
    KEY idx_intent_claim (status, id),
    KEY idx_intent_retry (status, next_retry_at, id)
) ENGINE=InnoDB COMMENT='异步流转激活意图表：决策单元同批落库，异步驱动按段续跑，恢复扫描补投';