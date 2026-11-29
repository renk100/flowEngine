/** 模块说明：流程引擎源码文件 IdempotencyGuardTest.java。 */
package com.workflow.infra.idempotent;

import com.workflow.TestDoubles;
import com.workflow.api.dto.ApiResponse;
import com.workflow.resolver.SystemBusyException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IdempotencyGuardTest {

    @Test
    /** 方法说明：验证 `returnsCachedSuccessForSameCommandAndSamePayloadHash` 场景下的业务结果和边界行为。 */
    void returnsCachedSuccessForSameCommandAndSamePayloadHash() {
        IdempotencyStore store = TestDoubles.idempotencyStore();
        IdempotencyGuard guard = new IdempotencyGuard(store, Duration.ofMinutes(5));
        AtomicInteger calls = new AtomicInteger();

        ApiResponse<String> first = guard.guard("cmd-1", "hash-a", () -> {
            calls.incrementAndGet();
            return ApiResponse.ok("ok");
        });
        ApiResponse<String> second = guard.guard("cmd-1", "hash-a", () -> {
            calls.incrementAndGet();
            return ApiResponse.ok("again");
        });

        assertTrue(first.success());
        assertEquals("ok", second.data());
        assertEquals(1, calls.get());
    }

    @Test
    /** 方法说明：验证 `rejectsSameCommandWithDifferentPayloadHash` 场景下的业务结果和边界行为。 */
    void rejectsSameCommandWithDifferentPayloadHash() {
        IdempotencyGuard guard = new IdempotencyGuard(TestDoubles.idempotencyStore(), Duration.ofMinutes(5));

        guard.guard("cmd-1", "hash-a", () -> ApiResponse.ok("ok"));
        ApiResponse<String> duplicate = guard.guard("cmd-1", "hash-b", () -> ApiResponse.ok("bad"));

        assertFalse(duplicate.success());
        assertEquals("WF-1051", duplicate.errorCode());
    }

    @Test
    /** 方法说明：返回失败响应（而非抛异常）同样释放幂等锁，避免无效请求或背压错误占用 commandId。 */
    void errorEnvelopeReleasesLockSoRetryCanExecute() {
        IdempotencyStore store = TestDoubles.idempotencyStore();
        IdempotencyGuard guard = new IdempotencyGuard(store, Duration.ofMinutes(1));
        AtomicInteger attempts = new AtomicInteger();

        ApiResponse<String> first = guard.guard("error-1", "payload", () -> {
            attempts.incrementAndGet();
            return ApiResponse.error("WF-1001", "invalid request", false);
        });
        ApiResponse<String> retry = guard.guard("error-1", "payload", () -> {
            attempts.incrementAndGet();
            return ApiResponse.ok("recovered");
        });

        assertFalse(first.success());
        assertEquals("WF-1001", first.errorCode());
        assertTrue(retry.success(), "重试应重新执行，而不是命中缓存的失败响应");
        assertEquals("recovered", retry.data());
        assertEquals(2, attempts.get());
    }

    @Test
    /** 方法说明：系统繁忙失败必须释放幂等锁——按可重试提示用同一 commandId 重试要能真正重新执行
     * （历史缺陷：失败被固化 30 分钟，重试只能拿到缓存失败）。 */
    void busyFailureReleasesLockSoRetryCanExecute() {
        IdempotencyStore store = TestDoubles.idempotencyStore();
        IdempotencyGuard guard = new IdempotencyGuard(store, Duration.ofMinutes(1));
        AtomicInteger attempts = new AtomicInteger();

        ApiResponse<String> first = guard.guard("busy-1", "payload", () -> {
            attempts.incrementAndGet();
            throw new SystemBusyException("worker queue is full");
        });
        ApiResponse<String> retry = guard.guard("busy-1", "payload", () -> {
            attempts.incrementAndGet();
            return ApiResponse.ok("recovered");
        });

        assertFalse(first.success());
        assertEquals("WF-3501", first.errorCode());
        assertTrue(first.retryable());
        assertTrue(retry.success(), "重试应真正重新执行并成功，而不是命中缓存的失败");
        assertEquals("recovered", retry.data());
        assertEquals(2, attempts.get());
    }

    @Test
    /** 方法说明：未知运行时异常同样释放幂等锁（守卫语义：只有成功结果固化；失败可由客户端安全重试）。 */
    void runtimeFailureReleasesLockSoRetryCanExecute() {
        IdempotencyStore store = TestDoubles.idempotencyStore();
        IdempotencyGuard guard = new IdempotencyGuard(store, Duration.ofMinutes(1));
        AtomicInteger attempts = new AtomicInteger();

        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> guard.guard("err-1", "payload", () -> {
                    attempts.incrementAndGet();
                    throw new IllegalStateException("transient kernel failure");
                }));
        ApiResponse<String> retry = guard.guard("err-1", "payload", () -> {
            attempts.incrementAndGet();
            return ApiResponse.ok("recovered");
        });

        assertTrue(retry.success());
        assertEquals(2, attempts.get());
    }
}
