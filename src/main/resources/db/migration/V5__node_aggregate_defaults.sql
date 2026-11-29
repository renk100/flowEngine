-- 节点聚合首次插入由状态 ChangeSet 驱动；历史库为兼容旧数据补齐必填列默认值。
ALTER TABLE node_aggregate
    MODIFY sign_strategy VARCHAR(32) NOT NULL DEFAULT 'UNKNOWN',
    MODIFY expected_count INT NOT NULL DEFAULT 1;
