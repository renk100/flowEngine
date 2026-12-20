/** 模块说明：保存当前请求或异步命令的租户身份。 */
package com.workflow.tenant;


/**
 * 租户上下文是线程绑定且可关闭的作用域。
 *
 * <p>租户值只允许安全的标识符字符，因此即使被记录到日志或作为数据源路由键也不会形成注入面。
 * 未建立上下文的内部历史数据统一落在 {@value #LEGACY_TENANT}，新公网请求由过滤器强制要求请求头。</p>
 */
public final class TenantContext {
    public static final String HEADER = "X-Tenant-Id";
    public static final String LEGACY_TENANT = "legacy";
    private static final ThreadLocal<String> CURRENT = new ThreadLocal<>();

    private TenantContext() { }

    /** 方法说明：打开租户作用域，调用方必须用 try-with-resources 关闭。 */
    public static Scope open(String tenantId) {
        String normalized = normalize(tenantId);
        String previous = CURRENT.get();
        CURRENT.set(normalized);
        return () -> {
            if (previous == null) CURRENT.remove(); else CURRENT.set(previous);
        };
    }

    /** 方法说明：返回当前租户；后台历史任务未带上下文时明确归入 legacy。 */
    public static String currentOrLegacy() {
        String tenantId = CURRENT.get();
        return tenantId == null ? LEGACY_TENANT : tenantId;
    }

    /** 方法说明：规范化外部租户标识，拒绝空白、超长或 SQL/路径特殊字符。 */
    public static String normalize(String tenantId) {
        if (tenantId == null) {
            throw new IllegalArgumentException("X-Tenant-Id is required");
        }
        String value = tenantId.trim();
        if (!value.matches("[A-Za-z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("X-Tenant-Id must match [A-Za-z0-9_-]{1,64}");
        }
        return value;
    }

    /** 可关闭作用域，避免 Servlet 线程复用导致租户泄漏。 */
    @FunctionalInterface
    public interface Scope extends AutoCloseable {
        @Override void close();
    }
}
