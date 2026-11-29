/** 模块说明：幂等守卫——同一 commandId 的结果复用与并发穿透保护。 */
package com.workflow.infra.idempotent;

import com.workflow.api.dto.ApiResponse;
import com.workflow.resolver.SystemBusyException;

import java.time.Duration;
import java.util.Optional;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 幂等守卫，确保同一 commandId 必须对应同一请求摘要。
 *
 * <p>处理顺序：查历史（命中直接复用）→ 原子抢占 PROCESSING（并发只放一个穿透）→
 * 执行业务 → <b>仅成功结果固化</b>；异常或 {@code success=false} 响应都会释放 PROCESSING。</p>
 *
 * <p><b>为什么失败不固化</b>：失败结果固化会让"按提示用同一 commandId 重试"命中缓存失败，
 * 直到 TTL 到期才能重试（历史缺陷：WF-3501/WF-3301 提示 retryable=true 却被缓存 30 分钟）；
 * 也会让"修正载荷后用同一 commandId 重试"命中摘要不一致（WF-1051）。
 * 因此任何异常路径都释放 PROCESSING 记录（delete），让重试可以真正重新执行——
 * 失败请求本身不产生状态变更（内核基于乐观锁/不可变快照），重复执行失败是安全的。</p>
 *
 * <p>状态存储必须支持 put-if-absent（{@link IdempotencyStore}），
 * 否则并发请求可能同时穿透到 Workflow Kernel。</p>
 */
public class IdempotencyGuard {
    private static final Logger log = LoggerFactory.getLogger(IdempotencyGuard.class);
    private final IdempotencyStore store;
    private final Duration ttl;

    /** 方法说明：注入幂等状态存储和结果保留时间。 */
    public IdempotencyGuard(IdempotencyStore store, Duration ttl) {
        this.store = store;
        this.ttl = ttl;
    }

    @SuppressWarnings("unchecked")
    /** 方法说明：校验命令幂等状态，复用历史结果或执行一次新的业务操作。 */
    public <T> ApiResponse<T> guard(String commandId, String payloadHash, Supplier<ApiResponse<T>> action) {
        // ① 单次原子往返完成"查重 + 抢占 PROCESSING"，高并发下也只有一个调用方能穿透到业务执行
        long guardStarted = System.nanoTime();
        Optional<IdempotencyRecord> existing = store.getOrCreateProcessing(commandId, payloadHash, ttl);
        if (log.isDebugEnabled()) {
            log.debug("幂等抢占 commandId={} evalMs={}", commandId,
                    String.format("%.2f", (System.nanoTime() - guardStarted) / 1_000_000.0));
        }
        // ② 命中历史：摘要不一致拒绝复用；处理中告知客户端稍后再试；已固化结果直接回放
        if (existing.isPresent()) {
            IdempotencyRecord record = existing.get();
            if (!record.payloadHash().equals(payloadHash)) {
                log.warn("幂等键复用但请求摘要不一致 commandId={}", commandId);
                return ApiResponse.error("WF-1051", "commandId reused with different request payload", false);
            }
            if (record.status() == IdempotencyStatus.PROCESSING) {
                log.debug("命中处理中幂等记录 commandId={}", commandId);
                return ApiResponse.error("WF-1052", "request is still processing", true);
            }
            log.debug("命中幂等历史结果 commandId={} status={}", commandId, record.status());
            return (ApiResponse<T>) record.response();
        }
        // ③ 执行业务：仅成功响应固化；错误响应和异常都释放幂等锁，保证同 commandId 可重试
        try {
            ApiResponse<T> response = action.get();
            if (response == null) {
                releaseForRetry(commandId, "null-response");
                log.warn("幂等命令返回空结果（已释放幂等锁供重试） commandId={}", commandId);
                return null;
            }
            if (!response.success()) {
                releaseForRetry(commandId, response.errorCode());
                if (response.retryable()) {
                    log.warn("幂等命令返回可重试失败（已释放幂等锁供重试） commandId={} errorCode={}",
                            commandId, response.errorCode());
                } else {
                    log.debug("幂等命令返回业务失败（已释放幂等锁供重试） commandId={} errorCode={}",
                            commandId, response.errorCode());
                }
                return response;
            }
            long storeStarted = System.nanoTime();
            store.markSucceeded(commandId, payloadHash, response, ttl);
            if (log.isDebugEnabled()) {
                log.debug("幂等固化 commandId={} setMs={} totalMs={}", commandId,
                        String.format("%.2f", (System.nanoTime() - storeStarted) / 1_000_000.0),
                        String.format("%.2f", (System.nanoTime() - guardStarted) / 1_000_000.0));
            }
            log.debug("幂等命令执行成功 commandId={}", commandId);
            return response;
        } catch (SystemBusyException busy) {
            // 背压/队列满：返回可重试错误并释放锁，客户端同 commandId 重试可真正重新执行
            releaseForRetry(commandId, "system-busy");
            log.warn("幂等命令因系统繁忙结束（已释放幂等锁供重试） commandId={}", commandId);
            return ApiResponse.error("WF-3501", busy.getMessage(), true);
        } catch (RuntimeException error) {
            releaseForRetry(commandId, error.getClass().getSimpleName());
            // 已知业务冲突（如节点已终态 WF-3203）属于客户端重复/竞态，不应以 ERROR 刷屏；
            // 未知异常仍会由 WorkflowExceptionHandler 以 ERROR 记录，这里降到 WARN。
            log.warn("幂等命令执行异常（已释放幂等锁供重试） commandId={} type={}",
                    commandId, error.getClass().getSimpleName(), error);
            throw error;
        }
    }

    /** 方法说明：释放 PROCESSING 记录并记录归因日志——失败不固化，重试可重新穿透执行业务。 */
    private void releaseForRetry(String commandId, String reason) {
        try {
            store.delete(commandId);
        } catch (RuntimeException deleteError) {
            // 释放失败仅影响幂等记录留存（异常路径不会固化成功结果），不改变本次错误返回；
            // 记录 WARN 供排查（Redis 不可用时删除会失败，此时记录本来也未建立）。
            log.warn("幂等锁释放失败 commandId={} reason={} error={}",
                    commandId, reason, deleteError.getMessage());
        }
    }
}