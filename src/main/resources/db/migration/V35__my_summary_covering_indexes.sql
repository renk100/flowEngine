-- 个人工作台 /api/v1/my/summary 汇总统计与“我发起的”筛选覆盖索引：
-- 1. task_instance(tenant_id, assignee_id, status, delegator_id)：
--    同时支撑待办总数（COUNT(*)）纯覆盖索引扫描，以及代理待办（delegator_id IS NOT NULL）B+ 树范围定位（零回表；无代理待办时扫描 0 行）。
-- 2. process_instance(tenant_id, started_by, status, id)：
--    支撑“我发起（运行中）”COUNT(*) 纯覆盖索引扫描（免回表扫描历史已完结实例的 variables 大行），
--    同时加速 /api/v1/my/work-items?category=INITIATED&status=0 按 id DESC 键集翻页。
ALTER TABLE task_instance
    ADD INDEX IF NOT EXISTS idx_task_tenant_assignee_status_delegator (tenant_id, assignee_id, status, delegator_id);

ALTER TABLE process_instance
    ADD INDEX IF NOT EXISTS idx_instance_tenant_starter_status_id (tenant_id, started_by, status, id);
