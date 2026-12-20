/** 模块说明：接入层短时间窗口重复请求防抖过滤器，在 2 秒内拦截同一接口+参数+关键 Header 的重复提交。 */
package com.workflow.api.filter;

import tools.jackson.databind.ObjectMapper;
import com.workflow.api.dto.ApiResponse;
import com.workflow.infra.idempotent.RequestDeduplicationStore;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeMap;

/**
 * 2 秒（可配）短窗口请求指纹防抖守卫：
 * - 仅针对 /api/** 下的变更方法（POST/PUT/DELETE/PATCH），绝不拦截 GET/HEAD/OPTIONS。
 * - 指纹覆盖 HTTP Method + URI + 排序后的 Query 参数 + 稳定业务/认证 Header + 请求体字节。
 * - 自动排除每次请求必变的链路追踪与代理 Header（X-Request-Id / X-Trace-Id / X-B3-* 等）。
 */
public class RequestDeduplicationFilter extends OncePerRequestFilter {
    private static final Set<String> MUTATING_METHODS = Set.of("POST", "PUT", "DELETE", "PATCH");
    private static final Set<String> VOLATILE_HEADERS = Set.of(
            "x-request-id", "x-trace-id", "x-correlation-id", "x-real-ip", "x-amzn-trace-id");

    private final RequestDeduplicationStore store;
    private final Duration window;
    private final ObjectMapper objectMapper;

    /** 方法说明：创建请求指纹防抖过滤器。 */
    public RequestDeduplicationFilter(RequestDeduplicationStore store,
                                      Duration window,
                                      ObjectMapper objectMapper) {
        if (store == null) {
            throw new IllegalArgumentException("store is required");
        }
        if (window == null) {
            throw new IllegalArgumentException("window is required");
        }
        if (objectMapper == null) {
            throw new IllegalArgumentException("objectMapper is required");
        }
        this.store = store;
        this.window = window;
        this.objectMapper = objectMapper;
    }

    /** 方法说明：仅对 /api/ 下的变更请求计算指纹并拦截窗口内重复请求，异常或 5xx 时释放指纹允许重试。 */
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String method = request.getMethod() == null ? "" : request.getMethod().toUpperCase(Locale.ROOT);
        String uri = request.getRequestURI() == null ? "" : request.getRequestURI();
        if (!MUTATING_METHODS.contains(method) || !uri.startsWith("/api/")) {
            filterChain.doFilter(request, response);
            return;
        }

        CachedBodyHttpServletRequest wrappedRequest = new CachedBodyHttpServletRequest(request);
        if (wrappedRequest.isBodyTooLarge()) {
            filterChain.doFilter(wrappedRequest, response);
            return;
        }

        String fingerprint = computeFingerprint(wrappedRequest, method, uri);
        String ownerToken = store.tryAcquireToken(fingerprint, window);
        if (ownerToken == null) {
            response.setStatus(429);
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            response.setContentType("application/json;charset=UTF-8");
            ApiResponse<Void> blocked = ApiResponse.error(
                    "WF-1053", "duplicate request blocked within deduplication window", true);
            response.getWriter().write(objectMapper.writeValueAsString(blocked));
            return;
        }

        boolean retainFingerprint = false;
        try {
            filterChain.doFilter(wrappedRequest, response);
            int status = response.getStatus();
            // 仅对成功或确定性业务拒绝（<500 且非 429）保留 2s 防抖指纹；5xx/未捕获异常按持锁令牌精确释放，允许立刻重试
            retainFingerprint = status < 500 && status != 429;
        } finally {
            if (!retainFingerprint) {
                store.release(fingerprint, ownerToken);
            }
        }
    }

    /** 方法说明：对方法、URI、排序后的查询参数、关键 Header 与请求体计算 SHA-256 指纹。 */
    private String computeFingerprint(CachedBodyHttpServletRequest request, String method, String uri) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            updateUtf8(digest, method);
            updateUtf8(digest, "\n");
            updateUtf8(digest, uri);
            updateUtf8(digest, "\n");
            updateSortedQuery(digest, request.getQueryString());
            updateUtf8(digest, "\n");
            updateCanonicalHeaders(digest, request);
            updateUtf8(digest, "\n");
            digest.update(request.getCachedBody());
            byte[] hash = digest.digest();
            StringBuilder hex = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                hex.append(Character.forDigit((b >>> 4) & 0xF, 16));
                hex.append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 unavailable", error);
        }
    }

    /** 方法说明：将查询参数按字符串排序后写入摘要，消除参数顺序差异。 */
    private void updateSortedQuery(MessageDigest digest, String queryString) {
        if (queryString == null || queryString.isEmpty()) {
            return;
        }
        String[] parts = queryString.split("&");
        Arrays.sort(parts);
        for (int i = 0; i < parts.length; i++) {
            if (!parts[i].isEmpty()) {
                if (i > 0) {
                    updateUtf8(digest, "&");
                }
                updateUtf8(digest, parts[i]);
            }
        }
    }

    /** 方法说明：将白名单内请求头按名称排序、值排序后写入摘要，保证跨请求稳定。 */
    private void updateCanonicalHeaders(MessageDigest digest, HttpServletRequest request) {
        var headerNames = request.getHeaderNames();
        if (headerNames == null) {
            return;
        }
        TreeMap<String, List<String>> canonical = new TreeMap<>();
        while (headerNames.hasMoreElements()) {
            String rawName = headerNames.nextElement();
            if (rawName == null) {
                continue;
            }
            String lower = rawName.toLowerCase(Locale.ROOT);
            if (!isIncludedHeader(lower)) {
                continue;
            }
            List<String> values = Collections.list(request.getHeaders(rawName));
            Collections.sort(values);
            canonical.computeIfAbsent(lower, ignored -> new ArrayList<>()).addAll(values);
        }
        canonical.forEach((name, values) -> {
            Collections.sort(values);
            updateUtf8(digest, name);
            updateUtf8(digest, ":");
            updateUtf8(digest, String.join(",", values));
            updateUtf8(digest, "\n");
        });
    }

    /** 方法说明：判断请求头是否纳入指纹，排除链路追踪、代理等易变头。 */
    private boolean isIncludedHeader(String lowerName) {
        if (VOLATILE_HEADERS.contains(lowerName)
                || lowerName.startsWith("x-b3-")
                || lowerName.startsWith("x-forwarded-")) {
            return false;
        }
        return "authorization".equals(lowerName)
                || "cookie".equals(lowerName)
                || lowerName.startsWith("x-");
    }

    /** 方法说明：以 UTF-8 编码将文本写入摘要。 */
    private void updateUtf8(MessageDigest digest, String text) {
        digest.update(text.getBytes(StandardCharsets.UTF_8));
    }
}
