-- 子流程（独立实例模式）支持：
-- 1) process_instance 增加父链路列（完成后回调定位 + 嵌套深度限制）；
-- 2) 新增 sub_process_relation 父子等待关系表（条件判定/恢复追踪的唯一事实来源）。
ALTER TABLE process_instance
    ADD COLUMN IF NOT EXISTS parent_process_instance_id BIGINT NULL COMMENT '父流程实例 ID（子流程实例回填，用于完成后回调定位）' AFTER variables,
    ADD COLUMN IF NOT EXISTS parent_activity_id BIGINT NULL COMMENT '父流程子流程节点聚合 ID（parentActivityId）' AFTER parent_process_instance_id,
    ADD COLUMN IF NOT EXISTS sub_process_depth INT NOT NULL DEFAULT 0 COMMENT '子流程嵌套深度，根流程为 0，超过上限拒绝启动' AFTER parent_activity_id;

ALTER TABLE process_instance
    ADD INDEX IF NOT EXISTS idx_instance_parent (parent_process_instance_id, parent_activity_id, id);

CREATE TABLE IF NOT EXISTS sub_process_relation (
    id BIGINT NOT NULL COMMENT '关系 ID，使用子流程实例 ID 保证重放幂等',
    parent_instance_id BIGINT NOT NULL COMMENT '父流程实例 ID',
    parent_execution_id BIGINT NOT NULL COMMENT '父流程等待 Token 的 Execution ID',
    parent_node_id BIGINT NOT NULL COMMENT '父流程子流程节点聚合 ID（parentActivityId）',
    parent_node_def_key VARCHAR(64) NOT NULL COMMENT '父流程子流程节点 key',
    child_instance_id BIGINT NOT NULL COMMENT '子流程实例 ID',
    child_process_def_id BIGINT NOT NULL COMMENT '子流程定义 ID',
    child_process_def_version INT NOT NULL COMMENT '子流程定义版本',
    child_process_key VARCHAR(128) NULL COMMENT '子流程定义业务 key（设计期静态配置）',
    completion_condition VARCHAR(16) NOT NULL DEFAULT 'ALL' COMMENT '完成条件：ALL/ANY/M_OF_N',
    required_count INT NOT NULL DEFAULT 1 COMMENT 'M-of-N 完成个数，ALL/ANY 忽略',
    on_error_policy VARCHAR(16) NOT NULL DEFAULT 'WAIT' COMMENT '子流程异常终止策略：WAIT/CONTINUE/TERMINATE_PARENT',
    writeback_variables JSON NULL COMMENT '子流程完成后回写父流程的变量名列表',
    status VARCHAR(16) NOT NULL DEFAULT 'CREATED' COMMENT 'CREATED/COMPLETED/TERMINATED/FAILED',
    created_at DATETIME NOT NULL COMMENT '关系创建时间',
    completed_at DATETIME NULL COMMENT '子流程终态时间',
    updated_at DATETIME NOT NULL COMMENT '最近更新时间',
    PRIMARY KEY (id),
    UNIQUE KEY uk_relation_child (child_instance_id),
    KEY idx_relation_parent (parent_instance_id, parent_node_id, status, id),
    KEY idx_relation_parent_status (parent_instance_id, status, parent_node_id)
) ENGINE=InnoDB COMMENT='父子流程等待关系表：父流程等待条件判定与恢复追踪的唯一事实来源';