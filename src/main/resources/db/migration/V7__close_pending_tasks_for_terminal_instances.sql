-- 历史异常数据修复：终态实例如果仍有待办，说明实例提前终态，不能销毁待办事实，
-- 应恢复为 RUNNING 后继续处理。正常进入终态的实例不应命中该条件。
UPDATE process_instance instance
SET instance.status = 0,
    instance.finished_at = NULL
WHERE instance.status IN (1, 2)
  AND EXISTS (
      SELECT 1
      FROM task_instance task
      WHERE task.instance_id = instance.id
        AND task.status = 0
  );

-- 同步恢复根 Execution；节点 key 取待办任务所属节点聚合，避免重启后仍停留在 COMPLETED。
UPDATE execution_runtime runtime
JOIN (
    SELECT task.instance_id, MIN(aggregate.node_def_key) AS node_def_key
    FROM task_instance task
    JOIN node_aggregate aggregate ON aggregate.id = task.node_id
    WHERE task.status = 0
    GROUP BY task.instance_id
) pending ON pending.instance_id = runtime.instance_id
SET runtime.current_node_key = pending.node_def_key,
    runtime.token_state = 'WAITING',
    runtime.updated_at = NOW()
WHERE runtime.scope_state = 'ROOT'
  AND runtime.token_state = 'COMPLETED';
