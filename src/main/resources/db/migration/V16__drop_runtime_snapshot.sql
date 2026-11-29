-- 删除未使用的规划表 runtime_snapshot：无任何运行时消费者（WAL 才是事实来源），
-- 快照骨架代码已移除，避免开源用户困惑。
DROP TABLE IF EXISTS runtime_snapshot;
