-- 已有库升级脚本：补齐表级注释和生产查询索引。
-- 该脚本由部署流水线执行一次；执行前请确认索引不存在，避免重复创建。

ALTER TABLE process_instance COMMENT = '流程实例控制面主表，记录定义绑定和生命周期';
ALTER TABLE current_nodes COMMENT = '实例当前活动节点索引，面向运行时查询';
ALTER TABLE node_aggregate COMMENT = '人工节点聚合状态和节点级 CAS 版本';
ALTER TABLE task_instance COMMENT = '人工任务表，状态通过任务版本 CAS 更新';
ALTER TABLE execution_runtime COMMENT = '流程运行时 Token/Scope 持久化表，WAL 快照恢复事实来源';
ALTER TABLE form_variable COMMENT = '流程变量当前值表，条件网关读取的持久化基线';
ALTER TABLE task_relation COMMENT = '加签和转办任务关系表，支持任务链路审计和重放幂等';
ALTER TABLE audit_log COMMENT = '不可变流程动作审计表';
ALTER TABLE pending_change COMMENT = '流程引擎 WAL，已确认变更的事实来源';
ALTER TABLE shard_flush_offset COMMENT = '各分片 WAL 刷盘检查点';
ALTER TABLE dead_letter COMMENT = '不可恢复 ChangeSet 隔离表';
ALTER TABLE instance_flag COMMENT = '实例异常状态标志，驱动告警和人工处理';
ALTER TABLE scheduled_job COMMENT = '轻量级持久化调度任务表，使用 SKIP LOCKED 领取';
ALTER TABLE node_transition_log COMMENT = '实例节点流转历史表';
ALTER TABLE join_arrival COMMENT = 'Join 半汇聚到达记录，支持崩溃恢复和幂等清理';
ALTER TABLE runtime_snapshot COMMENT = '规划中快照表，当前无运行时消费者；WAL 才是事实来源';
ALTER TABLE process_definition COMMENT = '流程定义版本表，编译后按版本注册执行图';

CREATE INDEX IF NOT EXISTS idx_task_node ON task_instance(node_id, status, id);
CREATE INDEX IF NOT EXISTS idx_task_instance_status ON task_instance(instance_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_execution_node ON execution_runtime(instance_id, current_node_key, token_state);
CREATE INDEX IF NOT EXISTS idx_execution_lsn ON execution_runtime(last_applied_lsn);
CREATE INDEX IF NOT EXISTS idx_relation_parent ON task_relation(parent_task_id, relation_type, created_at);
CREATE INDEX IF NOT EXISTS idx_relation_instance_node ON task_relation(instance_id, node_id, created_at);
CREATE INDEX IF NOT EXISTS idx_relation_child ON task_relation(child_task_id);
CREATE UNIQUE INDEX IF NOT EXISTS uk_relation_child ON task_relation(child_task_id, relation_type);
CREATE INDEX IF NOT EXISTS idx_audit_instance_time ON audit_log(instance_id, created_at, id);
CREATE INDEX IF NOT EXISTS idx_audit_task_time ON audit_log(task_id, created_at, id);
CREATE INDEX IF NOT EXISTS idx_audit_operator_time ON audit_log(operator_id, created_at);
CREATE INDEX IF NOT EXISTS idx_audit_action ON audit_log(action, created_at);
CREATE INDEX IF NOT EXISTS idx_wal_status_shard_lsn ON pending_change(status, shard_key, id);
CREATE INDEX IF NOT EXISTS idx_wal_dispatch ON pending_change(cross_node_dispatched, created_at, id);
CREATE UNIQUE INDEX IF NOT EXISTS uk_dead_pending ON dead_letter(pending_change_id);
CREATE INDEX IF NOT EXISTS idx_dead_status_time ON dead_letter(status, created_at);
CREATE INDEX IF NOT EXISTS idx_dead_instance ON dead_letter(instance_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_instance_flag_error ON instance_flag(has_pending_error, updated_at);
CREATE INDEX IF NOT EXISTS idx_job_due ON scheduled_job(status, scheduled_at, id);
CREATE INDEX IF NOT EXISTS idx_job_retry ON scheduled_job(status, next_retry_at, id);
CREATE INDEX IF NOT EXISTS idx_job_type_status ON scheduled_job(job_type, status, scheduled_at);
CREATE INDEX IF NOT EXISTS idx_transition_lsn ON node_transition_log(trigger_lsn);
CREATE INDEX IF NOT EXISTS idx_transition_target ON node_transition_log(instance_id, to_node_def_key, occurred_at);
CREATE INDEX IF NOT EXISTS idx_join_instance_node ON join_arrival(instance_id, join_node_key, arrived_at);
CREATE INDEX IF NOT EXISTS idx_join_execution ON join_arrival(execution_id);
CREATE INDEX IF NOT EXISTS idx_snapshot_created ON runtime_snapshot(created_at);
CREATE INDEX IF NOT EXISTS idx_definition_status ON process_definition(status, key_name, version);
CREATE INDEX IF NOT EXISTS idx_definition_updated ON process_definition(updated_at);
