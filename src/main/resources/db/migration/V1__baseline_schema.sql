-- 基线 schema（新库由 Flyway V1 全量创建；存量库由 baseline-on-migrate 跳过本版本）。
-- 说明：DDL 采用 MariaDB 10.11 兼容语法（IF NOT EXISTS 幂等），存量库可安全重放 V2..V12。
-- Workflow Engine 生产数据库基线（MySQL 8.x）。
-- 不声明跨表外键，避免 WAL 异步批量落库时形成跨表锁等待；关联完整性由 ChangeSet 顺序、实例路由和应用层 CAS 保证。

CREATE TABLE IF NOT EXISTS process_instance (
    id BIGINT NOT NULL COMMENT '流程实例 ID，全局唯一 Snowflake ID', process_def_id BIGINT NOT NULL COMMENT '流程定义 ID',
    process_def_version INT NOT NULL COMMENT '不可变流程定义版本', status TINYINT NOT NULL COMMENT '0 RUNNING，1 COMPLETED，2 CANCELED/REJECTED',
    started_by BIGINT NOT NULL DEFAULT 0 COMMENT '发起人用户 ID，系统发起为 0', variables JSON NULL COMMENT '启动变量快照',
    parent_process_instance_id BIGINT NULL COMMENT '父流程实例 ID（子流程实例回填，用于完成后回调定位）',
    parent_activity_id BIGINT NULL COMMENT '父流程子流程节点聚合 ID（parentActivityId）',
    sub_process_depth INT NOT NULL DEFAULT 0 COMMENT '子流程嵌套深度，根流程为 0，超过上限拒绝启动',
    started_at DATETIME NOT NULL COMMENT '实例启动时间', finished_at DATETIME NULL COMMENT '实例结束时间', PRIMARY KEY (id),
    KEY idx_instance_def (process_def_id, process_def_version, started_at), KEY idx_instance_status (status, started_at),
    KEY idx_instance_started_by (started_by, started_at), KEY idx_instance_parent (parent_process_instance_id, parent_activity_id, id)
) ENGINE=InnoDB COMMENT='流程实例控制面主表，记录定义绑定和生命周期';

CREATE TABLE IF NOT EXISTS current_nodes (
    instance_id BIGINT NOT NULL COMMENT '流程实例 ID', node_id BIGINT NOT NULL COMMENT '节点聚合 ID',
    node_def_key VARCHAR(64) NOT NULL COMMENT '编译定义中的节点 key', status VARCHAR(16) NOT NULL COMMENT 'ACTIVE/COMPLETED/CANCELED',
    activated_at DATETIME NOT NULL COMMENT '节点进入当前活动集合的时间', PRIMARY KEY (instance_id, node_id),
    KEY idx_current_nodes_status (instance_id, status, activated_at), KEY idx_current_nodes_key (instance_id, node_def_key, status)
) ENGINE=InnoDB COMMENT='实例当前活动节点索引，面向运行时查询';

CREATE TABLE IF NOT EXISTS node_aggregate (
    id BIGINT NOT NULL COMMENT '节点聚合 ID，全局唯一', instance_id BIGINT NOT NULL COMMENT '所属流程实例 ID',
    node_def_key VARCHAR(64) NOT NULL COMMENT '编译定义中的节点 key', sign_strategy VARCHAR(32) NOT NULL DEFAULT 'UNKNOWN' COMMENT '签核策略',
    expected_count INT NOT NULL DEFAULT 1 COMMENT '预期任务数量或签核人数', status TINYINT NOT NULL COMMENT '0 PENDING，1 APPROVED，2 REJECTED，3 JUMPED，4 VOIDED',
    version BIGINT NOT NULL DEFAULT 0 COMMENT '节点聚合乐观锁版本', last_applied_lsn BIGINT NOT NULL DEFAULT 0 COMMENT '最后应用 WAL LSN',
    created_at DATETIME(3) NOT NULL COMMENT '节点聚合创建时间', terminated_at DATETIME(3) NULL COMMENT '节点终态时间', PRIMARY KEY (id),
    UNIQUE KEY uk_instance_node (instance_id, node_def_key, created_at), KEY idx_node_instance (instance_id, created_at),
    KEY idx_node_instance_key (instance_id, node_def_key, created_at), KEY idx_node_lsn (last_applied_lsn)
) ENGINE=InnoDB COMMENT='人工节点聚合状态和节点级 CAS 版本';

CREATE TABLE IF NOT EXISTS task_instance (
    id BIGINT NOT NULL COMMENT '任务 ID，全局唯一 Snowflake ID，低位携带分片信息', instance_id BIGINT NOT NULL COMMENT '流程实例 ID',
    node_id BIGINT NOT NULL COMMENT '所属节点聚合 ID', assignee_id BIGINT NOT NULL COMMENT '当前处理人用户 ID',
    status TINYINT NOT NULL COMMENT '0 PENDING，1 APPROVED，2 REJECTED，3 TRANSFERRED，4 VOIDED，5 TIMEOUT',
    version BIGINT NOT NULL DEFAULT 0 COMMENT '任务独立乐观锁版本，不等同于节点版本', created_at DATETIME NOT NULL COMMENT '任务创建时间',
    finished_at DATETIME NULL COMMENT '任务完成或失效时间', PRIMARY KEY (id), KEY idx_task_instance_node (instance_id, node_id, status, id),
    KEY idx_task_node (node_id, status, id), KEY idx_task_assignee_status (assignee_id, status, created_at),
    KEY idx_task_instance_status (instance_id, status, created_at)
) ENGINE=InnoDB COMMENT='人工任务表，状态通过任务版本 CAS 更新';

CREATE TABLE IF NOT EXISTS execution_runtime (
    execution_id BIGINT NOT NULL COMMENT 'Execution Token ID，全局唯一', instance_id BIGINT NOT NULL COMMENT '流程实例 ID',
    process_def_id BIGINT NULL COMMENT '绑定的流程定义 ID', definition_version INT NULL COMMENT '绑定的流程定义版本',
    parent_execution_id BIGINT NULL COMMENT '父 Scope Execution ID，根节点为空', child_execution_ids JSON NOT NULL COMMENT '子 Execution ID 数组快照',
    current_node_key VARCHAR(64) NOT NULL COMMENT 'Token 当前节点 key', token_state VARCHAR(32) NOT NULL COMMENT 'ACTIVE/WAITING/JOINING/COMPLETED/CANCELED',
    scope_state VARCHAR(32) NOT NULL COMMENT 'ROOT/SUB_PROCESS/MULTI_INSTANCE/COMPENSATION', join_counter INT NOT NULL DEFAULT 0 COMMENT 'Join 到达数',
    loop_counter INT NOT NULL DEFAULT 0 COMMENT '自动循环计数', last_applied_lsn BIGINT NOT NULL DEFAULT 0 COMMENT '最后应用 WAL LSN',
    created_at DATETIME NOT NULL COMMENT 'Execution 创建时间', updated_at DATETIME NOT NULL COMMENT '最近更新时间', PRIMARY KEY (execution_id),
    KEY idx_execution_instance (instance_id, token_state, execution_id), KEY idx_execution_parent (parent_execution_id, token_state),
    KEY idx_execution_node (instance_id, current_node_key, token_state), KEY idx_execution_state (token_state, scope_state, updated_at),
    KEY idx_execution_lsn (last_applied_lsn)
) ENGINE=InnoDB COMMENT='流程运行时 Token/Scope 持久化表，WAL 快照恢复事实来源';

CREATE TABLE IF NOT EXISTS form_variable (
    instance_id BIGINT NOT NULL COMMENT '流程实例 ID', var_key VARCHAR(128) NOT NULL COMMENT '流程变量名', var_value TEXT NULL COMMENT '变量值',
    version BIGINT NOT NULL DEFAULT 0 COMMENT '变量乐观锁版本', updated_at DATETIME NOT NULL COMMENT '最近更新时间', PRIMARY KEY (instance_id, var_key),
    KEY idx_variable_version (instance_id, version)
) ENGINE=InnoDB COMMENT='流程变量当前值表，条件网关读取的持久化基线';

CREATE TABLE IF NOT EXISTS task_relation (
    id BIGINT NOT NULL COMMENT '关系 ID，使用子任务 ID 保证重放幂等', instance_id BIGINT NOT NULL COMMENT '流程实例 ID',
    node_id BIGINT NOT NULL COMMENT '节点聚合 ID', parent_task_id BIGINT NULL COMMENT '原任务 ID', child_task_id BIGINT NOT NULL COMMENT '新任务 ID',
    relation_type VARCHAR(16) NOT NULL COMMENT 'ADD_SIGN/TRANSFER', position VARCHAR(8) NOT NULL DEFAULT 'AFTER' COMMENT 'BEFORE/AFTER',
    created_at DATETIME NOT NULL COMMENT '关系创建时间', PRIMARY KEY (id), UNIQUE KEY uk_relation_child (child_task_id, relation_type),
    KEY idx_relation_parent (parent_task_id, relation_type, created_at), KEY idx_relation_instance_node (instance_id, node_id, created_at),
    KEY idx_relation_child (child_task_id)
) ENGINE=InnoDB COMMENT='加签和转办任务关系表，支持任务链路审计和重放幂等';

CREATE TABLE IF NOT EXISTS audit_log (
    id BIGINT NOT NULL COMMENT '审计 ID，按 WAL LSN 确定性生成', instance_id BIGINT NOT NULL COMMENT '流程实例 ID', node_id BIGINT NOT NULL COMMENT '动作节点 ID',
    task_id BIGINT NULL COMMENT '关联任务 ID，实例级动作可为空', operator_id BIGINT NOT NULL COMMENT '操作人 ID，系统动作使用 0',
    action VARCHAR(32) NOT NULL COMMENT 'APPROVE/REJECT/ADD_SIGN/TRANSFER/JUMP_TO_NODE 等', opinion TEXT NULL COMMENT '操作意见',
    effective TINYINT NOT NULL DEFAULT 1 COMMENT '0 无效，1 生效', trace_id VARCHAR(64) NOT NULL DEFAULT '' COMMENT '链路追踪 ID',
    created_at DATETIME NOT NULL COMMENT '审计时间', PRIMARY KEY (id), KEY idx_audit_instance_time (instance_id, created_at, id),
    KEY idx_audit_task_time (task_id, created_at, id), KEY idx_audit_operator_time (operator_id, created_at),
    KEY idx_audit_trace (trace_id, created_at), KEY idx_audit_action (action, created_at)
) ENGINE=InnoDB COMMENT='不可变流程动作审计表';

CREATE TABLE IF NOT EXISTS pending_change (
    id BIGINT NOT NULL COMMENT '本地 WAL 分配的 Snowflake LSN，MySQL 仅保存镜像', instance_id BIGINT NOT NULL COMMENT '流程实例 ID',
    shard_key INT NOT NULL COMMENT '静态取模分片编号', trace_id VARCHAR(64) NOT NULL DEFAULT '' COMMENT '链路追踪 ID',
    group_commit_channel INT NULL COMMENT 'Group Commit 通道编号', change_set JSON NOT NULL COMMENT '完整不可变 ChangeSet JSON',
    status TINYINT NOT NULL COMMENT '0 CONFIRMED，1 FLUSHED，2 DEAD_LETTERED', cross_node_dispatched TINYINT NOT NULL DEFAULT 1 COMMENT '跨节点信号投递标志',
    created_at DATETIME NOT NULL COMMENT 'WAL 写入时间', flushed_at DATETIME NULL COMMENT '业务表刷盘完成时间', PRIMARY KEY (id),
    KEY idx_wal_status_shard_lsn (status, shard_key, id), KEY idx_wal_instance_lsn (instance_id, id),
    KEY idx_wal_dispatch (cross_node_dispatched, created_at, id), KEY idx_wal_trace (trace_id, id)
) ENGINE=InnoDB COMMENT='流程引擎 WAL，已确认变更的事实来源';

CREATE TABLE IF NOT EXISTS shard_flush_offset (
    shard_key INT NOT NULL COMMENT '静态取模分片编号', last_flushed_lsn BIGINT NOT NULL DEFAULT 0 COMMENT '已刷盘最大 WAL LSN',
    updated_at DATETIME NOT NULL COMMENT '检查点更新时间', PRIMARY KEY (shard_key), KEY idx_flush_lsn (last_flushed_lsn)
) ENGINE=InnoDB COMMENT='各分片 WAL 刷盘检查点';

CREATE TABLE IF NOT EXISTS dead_letter (
    id BIGINT NOT NULL COMMENT '死信记录 ID = pending_change_id(WAL LSN)，确定性主键，重放幂等', pending_change_id BIGINT NOT NULL COMMENT '对应 pending_change.id',
    instance_id BIGINT NOT NULL COMMENT '流程实例 ID', error_detail TEXT NOT NULL COMMENT '不可恢复错误详情',
    status TINYINT NOT NULL COMMENT '0 PENDING，1 HANDLED', created_at DATETIME NOT NULL COMMENT '死信产生时间', PRIMARY KEY (id),
    UNIQUE KEY uk_dead_pending (pending_change_id), KEY idx_dead_status_time (status, created_at), KEY idx_dead_instance (instance_id, status, created_at)
) ENGINE=InnoDB COMMENT='不可恢复 ChangeSet 隔离表';

CREATE TABLE IF NOT EXISTS instance_flag (
    instance_id BIGINT NOT NULL COMMENT '流程实例 ID', has_pending_error TINYINT NOT NULL DEFAULT 0 COMMENT '0 正常，1 存在待处理错误',
    error_summary VARCHAR(256) NULL COMMENT '最近错误摘要', updated_at DATETIME NOT NULL COMMENT '标志更新时间', PRIMARY KEY (instance_id),
    KEY idx_instance_flag_error (has_pending_error, updated_at)
) ENGINE=InnoDB COMMENT='实例异常状态标志，驱动告警和人工处理';

CREATE TABLE IF NOT EXISTS scheduled_job (
    id BIGINT NOT NULL COMMENT '调度任务 ID，按 ChangeSet LSN 确定性生成', job_type VARCHAR(32) NOT NULL COMMENT 'TIMEOUT/RECONCILE/RETRY 等',
    payload JSON NOT NULL COMMENT '任务载荷，必须包含幂等信息', scheduled_at DATETIME NOT NULL COMMENT '计划执行时间',
    status TINYINT NOT NULL COMMENT '0 PENDING，1 RUNNING，2 DONE，3 RETRY，4 ABANDONED', attempt_count INT NOT NULL DEFAULT 0 COMMENT '尝试次数',
    max_attempts INT NOT NULL DEFAULT 5 COMMENT '最大尝试次数', next_retry_at DATETIME NULL COMMENT '下一次重试时间',
    claimed_at DATETIME NULL COMMENT '领取时间（RUNNING 租约起点），超时未完成由回收扫描重置重调度',
    created_at DATETIME NOT NULL COMMENT '创建时间',
    PRIMARY KEY (id), KEY idx_job_due (status, scheduled_at, id), KEY idx_job_retry (status, next_retry_at, id),
    KEY idx_job_type_status (job_type, status, scheduled_at), KEY idx_job_stale_claim (status, claimed_at, id)
) ENGINE=InnoDB COMMENT='轻量级持久化调度任务表，使用 SKIP LOCKED 领取';

CREATE TABLE IF NOT EXISTS node_transition_log (
    id BIGINT NOT NULL COMMENT '流转记录 ID，按 ChangeSet 生成且重放幂等', instance_id BIGINT NOT NULL COMMENT '流程实例 ID',
    from_node_def_key VARCHAR(64) NULL COMMENT '来源节点 key，启动时为空', to_node_def_key VARCHAR(64) NOT NULL COMMENT '目标节点 key',
    transition_type VARCHAR(16) NOT NULL COMMENT 'START/MOVE/JUMP/REJECT 等', trigger_lsn BIGINT NOT NULL COMMENT '触发流转的 WAL LSN',
    occurred_at DATETIME NOT NULL COMMENT '流转时间', PRIMARY KEY (id), KEY idx_transition_instance_time (instance_id, occurred_at, id),
    KEY idx_transition_lsn (trigger_lsn), KEY idx_transition_target (instance_id, to_node_def_key, occurred_at)
) ENGINE=InnoDB COMMENT='实例节点流转历史表';

CREATE TABLE IF NOT EXISTS join_arrival (
    instance_id BIGINT NOT NULL COMMENT '流程实例 ID', join_node_key VARCHAR(64) NOT NULL COMMENT 'Join 节点 key', execution_id BIGINT NOT NULL COMMENT '到达 Execution ID',
    arrived_at DATETIME NOT NULL COMMENT '到达时间', PRIMARY KEY (instance_id, join_node_key, execution_id),
    KEY idx_join_instance_node (instance_id, join_node_key, arrived_at), KEY idx_join_execution (execution_id)
) ENGINE=InnoDB COMMENT='Join 半汇聚到达记录，支持崩溃恢复和幂等清理';

CREATE TABLE IF NOT EXISTS runtime_snapshot (
    instance_id BIGINT NOT NULL COMMENT '流程实例 ID', snapshot_lsn BIGINT NOT NULL COMMENT '快照对应 WAL LSN',
    snapshot_json JSON NOT NULL COMMENT '可选运行时快照，不替代 WAL', created_at DATETIME NOT NULL COMMENT '快照创建时间',
    PRIMARY KEY (instance_id, snapshot_lsn), KEY idx_snapshot_latest (instance_id, snapshot_lsn DESC), KEY idx_snapshot_created (created_at)
) ENGINE=InnoDB COMMENT='规划中快照表，当前无运行时消费者；WAL 才是事实来源';

CREATE TABLE IF NOT EXISTS process_definition (
    id BIGINT NOT NULL COMMENT '流程定义 ID', key_name VARCHAR(128) NOT NULL COMMENT '流程定义业务 key', name VARCHAR(128) NOT NULL COMMENT '显示名称',
    version INT NOT NULL COMMENT '流程定义版本，实例绑定后不可变', definition_json JSON NOT NULL COMMENT '原始流程定义 DSL',
    status TINYINT NOT NULL DEFAULT 1 COMMENT '0 DRAFT，1 ACTIVE，2 ARCHIVED', created_at DATETIME NOT NULL COMMENT '创建时间', updated_at DATETIME NOT NULL COMMENT '更新时间',
    PRIMARY KEY (id), UNIQUE KEY uk_definition_key_version (key_name, version), KEY idx_definition_status (status, key_name, version), KEY idx_definition_updated (updated_at)
) ENGINE=InnoDB COMMENT='流程定义版本表，编译后按版本注册执行图';

CREATE TABLE IF NOT EXISTS event_outbox (
    id BIGINT NOT NULL COMMENT '事件 ID，按 ChangeSet LSN 确定性生成',
    instance_id BIGINT NOT NULL COMMENT '流程实例 ID',
    node_id BIGINT NULL COMMENT '节点 ID，实例级事件可为空',
    event_type VARCHAR(64) NOT NULL COMMENT '事件类型，任务批量创建使用一条事件',
    subject_ids JSON NOT NULL COMMENT '事件涉及的任务或 Execution ID 数组',
    payload JSON NOT NULL COMMENT '事件业务载荷',
    trigger_lsn BIGINT NOT NULL COMMENT '触发事件的 WAL LSN',
    status TINYINT NOT NULL DEFAULT 0 COMMENT '0 PENDING，1 SENT，2 FAILED，3 PROCESSING（已领取派发中）',
    claimed_at DATETIME NULL COMMENT '领取时间（PROCESSING 租约起点），超时未完成由回收扫描重置重投',
    created_at DATETIME NOT NULL COMMENT '事件创建时间',
    PRIMARY KEY (id),
    KEY idx_event_pending (status, created_at, id),
    KEY idx_event_claim (status, id),
    KEY idx_event_instance (instance_id, created_at, id),
    KEY idx_event_type (event_type, status, created_at),
    KEY idx_event_stale_claim (status, claimed_at, id)
) ENGINE=InnoDB COMMENT='可靠事件 Outbox，外部通知的批量投递边界';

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
