/** 模块说明：流程引擎源码文件 IdempotencyStore.java。 */
package com.workflow.infra.idempotent;

import com.workflow.api.dto.ApiResponse;

import java.time.Duration;
import java.util.Optional;

/**
 * Storage abstraction. Production uses Redis, tests can use memory.
 */
public interface IdempotencyStore {
    /** 方法说明：定义按命令编号读取幂等记录的接口契约。 */
    Optional<IdempotencyRecord> get(String commandId);

    /** 方法说明：以原子方式登记命令正在处理，阻止并发重复执行。 */
    boolean putProcessingIfAbsent(String commandId, String payloadHash, Duration ttl);

    /**
     * 方法说明：原子 Token"读取或登记处理中"，一次往返完成查重 + 抢占。
     * 返回已存在的记录；返回 empty 表示本次调用成功登记 PROCESSING。
     */
    default Optional<IdempotencyRecord> getOrCreateProcessing(String commandId, String payloadHash, Duration ttl) {
        Optional<IdempotencyRecord> existing = get(commandId);
        if (existing.isPresent()) {
            return existing;
        }
        return putProcessingIfAbsent(commandId, payloadHash, ttl)
                ? Optional.empty()
                : get(commandId);
    }

    /** 方法说明：记录命令成功结果，使后续重试可以直接返回缓存响应。 */
    void markSucceeded(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl);

    /** 方法说明：记录命令失败结果，使后续重试复用同一失败响应。 */
    void markFailed(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl);

    /** 方法说明：删除指定命令的幂等记录，允许后续重新执行。 */
    void delete(String commandId);
}
