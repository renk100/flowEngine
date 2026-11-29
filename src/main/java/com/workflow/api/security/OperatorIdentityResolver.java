/** 模块说明：集中解析可信请求头与请求体操作人，统一防伪和本地兜底策略。 */
package com.workflow.api.security;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Objects;

/**
 * 操作人身份解析器：优先采用认证网关注入的 {@code X-Operator-Id}。
 *
 * <p>网关头与请求体同时存在且不一致时拒绝伪造；默认禁止缺失网关头时仅凭请求体
 * 自报非 0 操作人，只有显式开启 {@code workflow.security.allow-body-operator-fallback}
 * 才允许本地无网关联调。</p>
 */
@Component
public class OperatorIdentityResolver {
    public static final String HEADER = "X-Operator-Id";
    public static final String ATTRIBUTE = OperatorIdentityResolver.class.getName() + ".operatorId";

    private final boolean allowBodyOperatorFallback;

    /** 方法说明：注入本地无网关联调兜底开关。 */
    public OperatorIdentityResolver(
            @Value("${workflow.security.allow-body-operator-fallback:false}") boolean allowBodyOperatorFallback) {
        this.allowBodyOperatorFallback = allowBodyOperatorFallback;
    }

    /** 方法说明：解析网关头文本；缺失返回 null，非法数字按请求参数错误处理。 */
    public Long parseHeader(String rawHeader) {
        if (rawHeader == null || rawHeader.isBlank()) {
            return null;
        }
        try {
            return Long.valueOf(rawHeader.trim());
        } catch (NumberFormatException error) {
            throw new IllegalArgumentException("X-Operator-Id must be a number", error);
        }
    }

    /** 方法说明：按网关头优先、请求体受控兜底的顺序返回最终操作人。 */
    public Long resolve(Long headerOperatorId, Long bodyOperatorId) {
        if (headerOperatorId != null
                && bodyOperatorId != null
                && bodyOperatorId != 0L
                && !Objects.equals(headerOperatorId, bodyOperatorId)) {
            throw new SecurityException("请求头 X-Operator-Id 与请求体 operatorId 不一致，拒绝越权操作");
        }
        if (headerOperatorId != null) {
            return headerOperatorId;
        }
        if (!allowBodyOperatorFallback && bodyOperatorId != null && bodyOperatorId != 0L) {
            throw new SecurityException("缺少可信网关头 X-Operator-Id，禁止通过请求体自报 operatorId");
        }
        return bodyOperatorId == null ? 0L : bodyOperatorId;
    }
}
