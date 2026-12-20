/** 模块说明：验证公共 API 的租户头校验与线程上下文清理。 */
package com.workflow.tenant;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TenantContextFilterTest {
    @Test
    /** 方法说明：缺少租户头 fail-closed，并且请求结束后不得泄漏上次线程租户。 */
    void rejectsMissingHeaderAndClearsThreadContext() throws Exception {
        TenantContextFilter filter = new TenantContextFilter(tools.jackson.databind.json.JsonMapper.builder().build());
        MockHttpServletRequest missing = new MockHttpServletRequest("GET", "/api/v1/definitions");
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(missing, response, (request, ignored) -> { throw new AssertionError("chain must not run"); });
        assertEquals(400, response.getStatus());

        MockHttpServletRequest valid = new MockHttpServletRequest("GET", "/api/v1/definitions");
        valid.addHeader(TenantContext.HEADER, "tenant_a");
        filter.doFilter(valid, new MockHttpServletResponse(), (request, ignored) ->
                assertEquals("tenant_a", TenantContext.currentOrLegacy()));
        assertEquals(TenantContext.LEGACY_TENANT, TenantContext.currentOrLegacy());
    }
}
