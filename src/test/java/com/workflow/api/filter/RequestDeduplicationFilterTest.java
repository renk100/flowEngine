/** 模块说明：验证 2 秒请求指纹防抖过滤器的窗口拦截、Header 区分、易变链路头忽略与 GET 放行语义。 */
package com.workflow.api.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.api.controller.WorkflowInstanceController;
import com.workflow.api.dto.StartWorkflowHttpRequest;
import com.workflow.infra.idempotent.InMemoryRequestDeduplicationStore;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class RequestDeduplicationFilterTest {
    private final ObjectMapper objectMapper = Jackson2ObjectMapperBuilder.json().build();

    private MockMvc buildMvc(WorkflowInstanceService service,
                             InstanceQueryService queryService,
                             AtomicLong clockNanos) {
        var store = new InMemoryRequestDeduplicationStore(1000, Duration.ofSeconds(10), clockNanos::get);
        var filter = new RequestDeduplicationFilter(store, Duration.ofSeconds(2), objectMapper);
        var controller = new WorkflowInstanceController(service, queryService);
        return MockMvcBuilders.standaloneSetup(controller)
                .setMessageConverters(new MappingJackson2HttpMessageConverter(objectMapper))
                .addFilters(filter)
                .build();
    }

    @Test
    /** 方法说明：同一接口 + 相同参数及关键 Header 在 2 秒内重复提交返回 429 WF-1053，过窗口后重新放行。 */
    void blocksDuplicatePostWithinTwoSecondsAndAllowsAfterWindowExpires() throws Exception {
        WorkflowInstanceService service = mock(WorkflowInstanceService.class);
        InstanceQueryService queryService = mock(InstanceQueryService.class);
        WorkflowInstanceView view = new WorkflowInstanceView(
                101L, 11L, 1, 1001L, "RUNNING", 88L, Map.of("amount", 200),
                LocalDateTime.now(), null);
        when(service.start(any())).thenReturn(view);

        AtomicLong clockNanos = new AtomicLong(TimeUnit.SECONDS.toNanos(100));
        MockMvc mvc = buildMvc(service, queryService, clockNanos);
        String body = """
                {"processDefId":11,"definitionVersion":1,"startedBy":88,"variables":{"amount":200}}""";

        // 第 1 次请求正常穿透到 Controller 并解析 @RequestBody
        mvc.perform(post("/api/v1/instances/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "88")
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.instanceId").value(101));

        // 第 2 次（1500ms 后）完全相同参数与 Header + 不同的易变 X-Request-Id -> 必须拦截
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(1500));
        mvc.perform(post("/api/v1/instances/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "88")
                        .header("X-Request-Id", "req-retry-2")
                        .content(body))
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-1053"))
                .andExpect(jsonPath("$.retryable").value(true));

        // 超过 2000ms（再推进 600ms -> 累计 2100ms）后允许再次提交
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(600));
        mvc.perform(post("/api/v1/instances/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "88")
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));

        verify(service, times(2)).start(any());
    }

    @Test
    /** 方法说明：不同业务 Header、不同参数、以及 GET 只读请求在 2 秒内均不得误拦截。 */
    void allowsDifferentHeadersDifferentBodyAndAllGetRequestsWithinWindow() throws Exception {
        WorkflowInstanceService service = mock(WorkflowInstanceService.class);
        InstanceQueryService queryService = mock(InstanceQueryService.class);
        WorkflowInstanceView view = new WorkflowInstanceView(
                101L, 11L, 1, 1001L, "RUNNING", 88L, Map.of(),
                LocalDateTime.now(), null);
        when(service.start(any())).thenReturn(view);
        when(queryService.queryDetail(101L)).thenReturn(Optional.of(view));

        AtomicLong clockNanos = new AtomicLong(TimeUnit.SECONDS.toNanos(100));
        MockMvc mvc = buildMvc(service, queryService, clockNanos);

        String bodyA = """
                {"processDefId":11,"definitionVersion":1,"startedBy":88,"variables":{"amount":200}}""";
        String bodyB = """
                {"processDefId":11,"definitionVersion":1,"startedBy":88,"variables":{"amount":300}}""";

        mvc.perform(post("/api/v1/instances/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("Authorization", "Bearer token-user-1")
                        .content(bodyA))
                .andExpect(status().isOk());

        // 同参数但不同认证 Header -> 放行
        mvc.perform(post("/api/v1/instances/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("Authorization", "Bearer token-user-2")
                        .content(bodyA))
                .andExpect(status().isOk());

        // 同 Header 但不同请求体参数 -> 放行
        mvc.perform(post("/api/v1/instances/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("Authorization", "Bearer token-user-1")
                        .content(bodyB))
                .andExpect(status().isOk());

        // GET 只读请求连续调用多次 -> 永不拦截
        for (int i = 0; i < 3; i++) {
            mvc.perform(get("/api/v1/instances/101"))
                    .andExpect(status().isOk());
        }

        verify(service, times(3)).start(any());
    }

    @Test
    /** 方法说明：下游发生 5xx 瞬时异常时必须立即释放 2s 防抖指纹，允许客户端立刻合法重试。 */
    void releasesFingerprintWhenDownstreamFailsWith5xxSoImmediateRetrySucceeds() throws Exception {
        WorkflowInstanceService service = mock(WorkflowInstanceService.class);
        InstanceQueryService queryService = mock(InstanceQueryService.class);
        WorkflowInstanceView view = new WorkflowInstanceView(
                101L, 11L, 1, 1001L, "RUNNING", 88L, Map.of(),
                LocalDateTime.now(), null);
        when(service.start(any()))
                .thenThrow(new com.workflow.resolver.SystemBusyException("transient queue full"))
                .thenReturn(view);

        AtomicLong clockNanos = new AtomicLong(TimeUnit.SECONDS.toNanos(100));
        var store = new InMemoryRequestDeduplicationStore(1000, Duration.ofSeconds(10), clockNanos::get);
        var filter = new RequestDeduplicationFilter(store, Duration.ofSeconds(2), objectMapper);
        var controller = new WorkflowInstanceController(service, queryService);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new com.workflow.api.controller.WorkflowExceptionHandler())
                .setMessageConverters(new MappingJackson2HttpMessageConverter(objectMapper))
                .addFilters(filter)
                .build();

        String body = """
                {"processDefId":11,"definitionVersion":1,"startedBy":88,"variables":{}}""";

        // 首次调用返回 503 WF-3501 -> 过滤器自动释放指纹
        mvc.perform(post("/api/v1/instances/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "88")
                        .content(body))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("WF-3501"));

        // 仅 10ms 后立即重试相同请求 -> 不得被 429 拦截，正常成功返回 200
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(10));
        mvc.perform(post("/api/v1/instances/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "88")
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.instanceId").value(101));

        verify(service, times(2)).start(any());
    }

    @Test
    /** 方法说明：旧请求持有的陈旧令牌在窗口过期并被新请求重新占锁后，按旧令牌 release 不得误删新请求锁。 */
    void staleOwnerTokenReleaseDoesNotDeleteNewerRequestLock() {
        AtomicLong clockNanos = new AtomicLong(TimeUnit.SECONDS.toNanos(100));
        var store = new InMemoryRequestDeduplicationStore(1000, Duration.ofSeconds(10), clockNanos::get);
        String staleToken = store.tryAcquireToken("fp-race", Duration.ofSeconds(2));
        org.junit.jupiter.api.Assertions.assertNotNull(staleToken);

        // 超过 2 秒后，第 2 个请求抢占同一个指纹并获得新令牌
        clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(2100));
        String freshToken = store.tryAcquireToken("fp-race", Duration.ofSeconds(2));
        org.junit.jupiter.api.Assertions.assertNotNull(freshToken);
        org.junit.jupiter.api.Assertions.assertNotEquals(staleToken, freshToken);

        // 此时慢请求 1 用陈旧令牌释放 -> 不得影响第 2 个请求仍在有效期内的防抖锁
        store.release("fp-race", staleToken);
        org.junit.jupiter.api.Assertions.assertNull(store.tryAcquireToken("fp-race", Duration.ofSeconds(2)));

        // 使用真实新令牌释放后才恢复可抢占
        store.release("fp-race", freshToken);
        org.junit.jupiter.api.Assertions.assertNotNull(store.tryAcquireToken("fp-race", Duration.ofSeconds(2)));
    }
}
