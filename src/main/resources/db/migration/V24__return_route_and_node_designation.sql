-- 退回路由状态与动态指派记录表（兼容 MySQL 8.0 与 MariaDB 10.11）。
-- 1. node_designation: 记录前置审批节点对后续审批节点审批人或网关分支的动态指派（保留全历史，读取按最新生效）。
-- 2. return_route_state: 记录退回直送栈与退回至开始节点的等待状态，支持嵌套退回直送与重启恢复。

CREATE TABLE IF NOT EXISTS node_designation (
    id BIGINT NOT NULL COMMENT '主键ID（Snowflake/确定性生成）',
    instance_id BIGINT NOT NULL COMMENT '流程实例ID',
    source_node_key VARCHAR(64) NOT NULL COMMENT '发起指派的源节点key',
    source_task_id BIGINT NULL COMMENT '发起指派的任务ID',
    operator_id BIGINT NOT NULL DEFAULT 0 COMMENT '操作人ID',
    target_node_key VARCHAR(64) NOT NULL COMMENT '被指派的目标节点key（审批节点或网关节点）',
    designation_type VARCHAR(32) NOT NULL COMMENT '指派类型：ASSIGNEE / GATEWAY_BRANCH',
    values_json TEXT NOT NULL COMMENT '指派值JSON数组（审批人ID字符串列表或分支nodeKey列表）',
    trigger_lsn BIGINT NOT NULL DEFAULT 0 COMMENT '触发该指派的WAL LSN',
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    PRIMARY KEY (id),
    KEY idx_nd_inst_target_type_lsn (instance_id, target_node_key, designation_type, trigger_lsn, id),
    KEY idx_nd_inst (instance_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='动态指派记录表（审批人与网关分支）';

CREATE TABLE IF NOT EXISTS return_route_state (
    id BIGINT NOT NULL COMMENT '主键ID（Snowflake/确定性生成）',
    instance_id BIGINT NOT NULL COMMENT '流程实例ID',
    token_id BIGINT NOT NULL COMMENT '所属Token ID',
    return_from_node_key VARCHAR(64) NOT NULL COMMENT '发起退回的节点key',
    return_to_node_key VARCHAR(64) NOT NULL COMMENT '退回目标节点key（含开始节点）',
    return_mode VARCHAR(32) NOT NULL COMMENT '退回流向模式：DIRECT_RETURN / SEQUENTIAL',
    assignee_mode VARCHAR(32) NOT NULL DEFAULT 'CONFIGURED_ASSIGNEES' COMMENT '审批人策略：CONFIGURED_ASSIGNEES / HISTORICAL_APPROVERS',
    status VARCHAR(32) NOT NULL COMMENT '状态：ACTIVE / CONSUMED / CANCELED',
    trigger_lsn BIGINT NOT NULL DEFAULT 0 COMMENT '触发该退回记录的WAL LSN',
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    consumed_at DATETIME NULL COMMENT '消费或取消时间',
    PRIMARY KEY (id),
    KEY idx_rrs_inst_token_status (instance_id, token_id, status, trigger_lsn, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='退回路由状态表（直送栈与退回开始节点状态）';
