/** 模块说明：流程引擎源码文件 Constants.java。 */
package com.workflow.common;

/**
 * Engine tuning constants shared by worker, WAL, and scheduler modules.
 */
public final class Constants {
/** 方法说明：初始化 `Constants`，保存组件运行所需的依赖和初始状态。 */
    private Constants() {
    }

    public static final int SHARD_COUNT = 4096;
    public static final int MAX_QUEUE_SIZE_PRIMARY = 1000;
    public static final int MAX_QUEUE_SIZE_OVERFLOW = 5000;
    public static final int BATCH_SIZE_THRESHOLD = 50;
    public static final double EMA_ALPHA = 0.3;
    public static final long MIN_LINGER_MS = 5;
    public static final long MAX_LINGER_MS = 100;
    public static final long INITIAL_LINGER_ESTIMATE_MS = 20;
    public static final int WRITE_BUFFER_FLUSH_SIZE = 200;
    /** 每个运行时分片的有界落库队列容量，队列满时由上层执行背压。 */
    public static final int WRITE_BUFFER_QUEUE_CAPACITY = 1_000;
    /** 单个实例连续占用同一 Worker 的最大命令数，防止热点实例饿死其他实例。 */
    public static final int INSTANCE_COMMAND_QUOTA = 32;
    public static final long WRITE_BUFFER_FLUSH_LINGER_MS = 50;
    /** 跨分片异步真批量的默认 ChangeSet 上限，避免把大量多表变更塞进一个事务。 */
    public static final int WRITE_BUFFER_CROSS_SHARD_MAX_CHANGESETS = 32;
    /** 跨分片异步真批量的默认估算实体/控制工作单元上限。 */
    public static final int WRITE_BUFFER_CROSS_SHARD_MAX_ENTITIES = 256;
    /** 本地 WAL GC 的周期；GC 只删除所有相关分片 checkpoint 已覆盖的记录前缀。 */
    public static final long WAL_GC_INTERVAL_MS = 10_000;
    public static final long JOB_POLL_INTERVAL_MS = 500;
    /** API 等待分片 Worker 结果的最大时长，超时后由调用方按幂等键查询或重试。
     * 链路不稳定（长尾 RTT）环境可通过 WORKFLOW_COMMAND_WAIT_TIMEOUT_MS 放宽。 */
    public static final long COMMAND_WAIT_TIMEOUT_MS =
            Long.parseLong(System.getenv().getOrDefault("WORKFLOW_COMMAND_WAIT_TIMEOUT_MS", "3000"));
    public static final long CROSS_NODE_RECONCILE_INTERVAL_MS = 60_000;
    public static final int JOB_DEFAULT_MAX_ATTEMPTS = 5;
    public static final int WORKER_ID_BITS = 12;
    public static final int SEQUENCE_BITS = 10;
}
