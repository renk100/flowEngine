-- 命名统一：execution_runtime -> execution_token，execution_id -> token_id，
-- scope_state -> scope_type，child_execution_ids -> child_token_ids。
-- 仅改标识符，不改列类型、顺序、默认值或数据；存量行原样保留。
RENAME TABLE execution_runtime TO execution_token;

ALTER TABLE execution_token
    CHANGE COLUMN execution_id token_id BIGINT NOT NULL COMMENT 'Execution Token ID，全局唯一',
    CHANGE COLUMN parent_execution_id parent_token_id BIGINT NULL COMMENT '父 Scope Token ID，根节点为空',
    CHANGE COLUMN child_execution_ids child_token_ids JSON NOT NULL COMMENT '子 Token ID 数组快照',
    CHANGE COLUMN scope_state scope_type VARCHAR(32) NOT NULL COMMENT 'ROOT/SUB_PROCESS/MULTI_INSTANCE/COMPENSATION',
    RENAME INDEX idx_execution_instance TO idx_token_instance,
    RENAME INDEX idx_execution_parent TO idx_token_parent,
    RENAME INDEX idx_execution_node TO idx_token_node,
    RENAME INDEX idx_execution_state TO idx_token_state,
    RENAME INDEX idx_execution_lsn TO idx_token_lsn,
    COMMENT = '流程运行期 Token/Scope 持久化表，WAL 快照恢复事实来源';

ALTER TABLE join_arrival
    CHANGE COLUMN execution_id token_id BIGINT NOT NULL COMMENT '到达 Token ID',
    RENAME INDEX idx_join_execution TO idx_join_token;

ALTER TABLE activation_intent
    CHANGE COLUMN execution_id token_id BIGINT NOT NULL COMMENT '需要继续推进的 Execution Token ID';

ALTER TABLE sub_process_relation
    CHANGE COLUMN parent_execution_id parent_token_id BIGINT NOT NULL COMMENT '父流程等待 Token 的 Token ID';
