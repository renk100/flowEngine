-- 流程定义列表摘要冗余列与排序索引：避免 /api/v1/definitions 列表查询拉取并逐条解析大字段 definition_json。
ALTER TABLE process_definition
    ADD COLUMN IF NOT EXISTS start_node_key VARCHAR(128) NULL COMMENT '起始节点 Key（冗余自 definition_json，供列表免解析直读）' AFTER version,
    ADD COLUMN IF NOT EXISTS node_count INT NOT NULL DEFAULT 0 COMMENT '节点总数（冗余自 definition_json，供列表免解析直读）' AFTER start_node_key,
    ADD INDEX IF NOT EXISTS idx_definition_status_created (status, created_at, id);

-- 一次性回填存量历史记录的摘要列（仅处理合法 JSON 且尚未回填的行）。
UPDATE process_definition
SET start_node_key = COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(definition_json, '$.startNodeKey')), 'null'), 'start'),
    node_count = COALESCE(JSON_LENGTH(definition_json, '$.nodes'), 0)
WHERE JSON_VALID(definition_json)
  AND (start_node_key IS NULL OR (node_count = 0 AND JSON_LENGTH(definition_json, '$.nodes') > 0));
