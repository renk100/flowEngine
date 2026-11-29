/** 模块说明：将统一解析后的操作人注入控制器 @OperatorId 参数。 */
package com.workflow.api.security;

import org.springframework.core.MethodParameter;
import org.springframework.web.bind.support.WebDataBinderFactory;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.method.support.ModelAndViewContainer;

/**
 * {@code @OperatorId} 参数解析器。
 *
 * <p>优先读取请求体建议器写入的已校验操作人；没有请求体时退化为仅解析可信网关头，
 * 保持无 body 命令的兼容性。</p>
 */
public class OperatorIdArgumentResolver implements HandlerMethodArgumentResolver {
    private final OperatorIdentityResolver resolver;

    /** 方法说明：注入统一操作人解析器。 */
    public OperatorIdArgumentResolver(OperatorIdentityResolver resolver) {
        this.resolver = resolver;
    }

    @Override
    /** 方法说明：仅支持 Long 类型的 {@code @OperatorId} 参数。 */
    public boolean supportsParameter(MethodParameter parameter) {
        return parameter.hasParameterAnnotation(OperatorId.class)
                && (Long.class.equals(parameter.getParameterType())
                || long.class.equals(parameter.getParameterType()));
    }

    @Override
    /** 方法说明：返回已校验操作人；缺失时按可信网关头兜底解析。 */
    public Object resolveArgument(MethodParameter parameter, ModelAndViewContainer mavContainer,
                                  NativeWebRequest webRequest, WebDataBinderFactory binderFactory) {
        Object resolved = webRequest.getAttribute(OperatorIdentityResolver.ATTRIBUTE,
                RequestAttributes.SCOPE_REQUEST);
        if (resolved instanceof Long operatorId) {
            return operatorId;
        }
        Long operatorId = resolver.resolve(
                resolver.parseHeader(webRequest.getHeader(OperatorIdentityResolver.HEADER)), null);
        webRequest.setAttribute(OperatorIdentityResolver.ATTRIBUTE, operatorId,
                RequestAttributes.SCOPE_REQUEST);
        return operatorId;
    }
}
