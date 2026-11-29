-- 定义维度实例列表查询（GET /definitions/{id}/instances）排序索引：
-- 原 idx_instance_def(process_def_id, process_def_version, started_at) 无法直接服务
-- "process_def_id = ? ORDER BY started_at DESC, id DESC LIMIT 200"——version 在中间导致
-- 只能过滤后 filesort（实测 660K 行实例表、1.8 万行命中时 p95 达 560ms）。
-- 新索引去掉 version 并把 id 纳入排序键，让查询走索引反向扫描提前终止。
ALTER TABLE process_instance
    ADD INDEX IF NOT EXISTS idx_instance_def_started (process_def_id, started_at, id);
