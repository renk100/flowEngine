-- 任务委托派发与互斥配对列：支撑运行时自动派发待办、在途同步与“双方均可处理”模式下任一方完成即作废另一方。
ALTER TABLE task_instance
    ADD COLUMN IF NOT EXISTS delegator_id BIGINT NULL COMMENT '委托代办的原审批人ID（非委托任务为NULL）';

ALTER TABLE task_instance
    ADD COLUMN IF NOT EXISTS delegation_rule_id BIGINT NULL COMMENT '派发该代理任务命中的委托规则ID';

ALTER TABLE task_instance
    ADD COLUMN IF NOT EXISTS delegation_peer_task_id BIGINT NULL COMMENT '双方均可处理模式下互斥配对的对端任务ID';
