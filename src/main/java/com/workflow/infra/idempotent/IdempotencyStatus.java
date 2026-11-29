/** 模块说明：流程引擎源码文件 IdempotencyStatus.java。 */
package com.workflow.infra.idempotent;

/** Redis 幂等记录状态；PROCESSING 负责并发抢占，后两态负责结果复用。 */
public enum IdempotencyStatus {
    PROCESSING,
    SUCCEEDED,
    FAILED
}
