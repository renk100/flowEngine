/** 模块说明：验证命令幂等切面的载荷摘要兼容性和结果复用行为。 */
package com.workflow.api.idempotent;

import com.workflow.TestDoubles;
import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.ApproveRequest;
import com.workflow.api.security.OperatorId;
import com.workflow.infra.idempotent.IdempotencyGuard;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class IdempotentCommandAspectTest {

    @Test
    @SuppressWarnings("unchecked")
    /** 方法说明：载荷摘要必须与旧版 Objects.hash(action, pathId, operatorId, request) 完全一致。 */
    void payloadHashKeepsLegacyFormula() {
        IdempotencyGuard guard = mock(IdempotencyGuard.class);
        when(guard.guard(anyString(), anyString(), any())).thenReturn(ApiResponse.ok("ok"));
        DummyController proxy = proxy(new DummyController(), guard);

        ApproveRequest request = new ApproveRequest("cmd-1", "同意", Map.of("amount", 200));
        proxy.approve(10L, request, 88L);

        ArgumentCaptor<String> payloadHash = ArgumentCaptor.forClass(String.class);
        verify(guard).guard(eq("cmd-1"), payloadHash.capture(), any());
        assertEquals(Integer.toHexString(
                Objects.hash("approve", 10L, 88L, request)), payloadHash.getValue());
    }

    @Test
    /** 方法说明：相同 commandId + 相同载荷只执行一次；不同操作人复用 commandId 返回 WF-1051。 */
    void replaysSuccessAndRejectsDifferentOperator() {
        DummyController target = new DummyController();
        DummyController proxy = proxy(target,
                new IdempotencyGuard(TestDoubles.idempotencyStore(), Duration.ofMinutes(5)));

        ApproveRequest request = new ApproveRequest("cmd-1", "同意", Map.of("amount", 200));
        ApiResponse<String> first = proxy.approve(10L, request, 88L);
        ApiResponse<String> replay = proxy.approve(10L, request, 88L);
        ApiResponse<String> conflict = proxy.approve(10L, request, 99L);

        assertTrue(first.success());
        assertEquals(first, replay);
        assertFalse(conflict.success());
        assertEquals("WF-1051", conflict.errorCode());
        assertEquals(1, target.calls.get());
    }

    @Test
    /** 方法说明：空白 commandId 在进入幂等守卫前被拒绝。 */
    void rejectsBlankCommandId() {
        DummyController proxy = proxy(new DummyController(),
                new IdempotencyGuard(TestDoubles.idempotencyStore(), Duration.ofMinutes(5)));

        assertThrows(IllegalArgumentException.class,
                () -> proxy.approve(10L, new ApproveRequest(" ", null, null), 88L));
    }

    /** 方法说明：为目标控制器创建挂载幂等切面的 AspectJ 代理。 */
    private DummyController proxy(DummyController target, IdempotencyGuard guard) {
        AspectJProxyFactory factory = new AspectJProxyFactory(target);
        factory.addAspect(new IdempotentCommandAspect(guard));
        return factory.getProxy();
    }

    /** 测试用最小控制器，参数注解与真实审批端保持一致。 */
    static class DummyController {
        private final AtomicInteger calls = new AtomicInteger();

        /** 方法说明：测试用审批端点：记录调用次数并返回成功响应，供幂等切面拦截验证。 */
        @IdempotentCommand("approve")
        public ApiResponse<String> approve(
                @PathVariable Long taskId,
                @RequestBody ApproveRequest request,
                @OperatorId Long operatorId) {
            calls.incrementAndGet();
            return ApiResponse.ok("ok");
        }
    }
}
