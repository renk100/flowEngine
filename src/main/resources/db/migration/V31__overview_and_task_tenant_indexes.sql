-- 总览页聚合统计与全量待办/任务列表查询的租户覆盖索引：
-- 1. process_instance(tenant_id, status)：支撑总览页按租户 GROUP BY status 纯索引扫描（Using index），免回表与 filesort。
-- 2. task_instance(tenant_id, status, id)：同时支撑总览页按租户 GROUP BY status 纯索引扫描，
--    以及 /api/v1/tasks?status=0&limit=N 反向索引扫描提前终止（避免扫大量已完结任务或全表排序）。
-- 3. task_instance(tenant_id, id)：支撑无状态过滤的全量任务列表按 id DESC LIMIT N 提前终止。
ALTER TABLE process_instance
    ADD INDEX IF NOT EXISTS idx_instance_tenant_status (tenant_id, status);

ALTER TABLE task_instance
    ADD INDEX IF NOT EXISTS idx_task_tenant_status_id (tenant_id, status, id),
    ADD INDEX IF NOT EXISTS idx_task_tenant_id (tenant_id, id);
