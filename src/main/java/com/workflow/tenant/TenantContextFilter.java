/** 模块说明：在所有公共 API 调用前建立并在完成后清理租户上下文。 */
package com.workflow.tenant;

import com.workflow.api.dto.ApiResponse;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;

/** 公网 API 缺少或携带非法租户头时 fail-closed，防止默认租户越权。 */
public final class TenantContextFilter extends OncePerRequestFilter {
    private static final Logger log = LoggerFactory.getLogger(TenantContextFilter.class);
    private final ObjectMapper objectMapper;

    public TenantContextFilter(ObjectMapper objectMapper) { this.objectMapper = objectMapper; }

    @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                              FilterChain filterChain) throws ServletException, IOException {
        String rawTenant = request.getHeader(TenantContext.HEADER);
        try (TenantContext.Scope ignored = TenantContext.open(rawTenant)) {
            filterChain.doFilter(request, response);
        } catch (IllegalArgumentException invalid) {
            log.warn("租户边界拒绝 method={} uri={} reason={}", request.getMethod(), request.getRequestURI(), invalid.getMessage());
            response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
            response.setCharacterEncoding("UTF-8");
            response.setContentType("application/json;charset=UTF-8");
            response.getWriter().write(objectMapper.writeValueAsString(ApiResponse.error("WF-1001", invalid.getMessage(), false)));
        }
    }
}
