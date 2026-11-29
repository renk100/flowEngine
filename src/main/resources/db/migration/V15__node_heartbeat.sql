-- 节点心跳：防止两个进程配置同一 nodeId（会同时消费同一分片 → 重复执行/重复建任务）。
-- 启动时抢占心跳（30 秒租约），存活节点周期续约；同 nodeId 的后来者启动失败。
CREATE TABLE IF NOT EXISTS node_heartbeat (
    node_id INT NOT NULL COMMENT '节点编号（同时作为 Snowflake workerId）',
    last_seen DATETIME NOT NULL COMMENT '最近心跳时间（启动/周期续约写入）',
    node_info VARCHAR(256) NULL COMMENT '节点描述（主机名/端口等，便于运维识别）',
    PRIMARY KEY (node_id)
) ENGINE=InnoDB COMMENT='节点心跳与同 nodeId 冲突检测表';
