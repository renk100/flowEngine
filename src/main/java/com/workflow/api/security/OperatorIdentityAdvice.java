/** 模块说明：在请求体反序列化后统一校验操作人身份，并将结果写入请求作用域。 */
package com.workflow.api.security;

import com.workflow.api.dto.CommandRequest;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.servlet.mvc.method.annotation.RequestBodyAdviceAdapter;

import java.lang.reflect.Type;

/**
 * 请求体操作人校验：所有实现 {@link CommandRequest} 的写命令统一走这里。
 *
 * <p>控制器不再逐个解析 {@code X-Operator-Id}；解析结果写入请求属性，由
 * {@link OperatorIdArgumentResolver} 注入到 {@code @OperatorId} 参数。</p>
 */
@ControllerAdvice
public class OperatorIdentityAdvice extends RequestBodyAdviceAdapter {
    private final OperatorIdentityResolver resolver;

    /** 方法说明：注入统一操作人解析器。 */
    public OperatorIdentityAdvice(OperatorIdentityResolver resolver) {
        this.resolver = resolver;
    }

    @Override
    /** 方法说明：仅处理声明为写命令请求的请求体。 */
    public boolean supports(MethodParameter methodParameter, Type targetType,
                            Class<? extends HttpMessageConverter<?>> converterType) {
        return CommandRequest.class.isAssignableFrom(methodParameter.getParameterType());
    }

    @Override
    /** 方法说明：反序列化后校验头/体一致性，并缓存最终操作人供参数解析器读取。 */
    public Object afterBodyRead(Object body, HttpInputMessage inputMessage, MethodParameter parameter,
                                Type targetType, Class<? extends HttpMessageConverter<?>> converterType) {
        if (body instanceof CommandRequest request) {
            Long headerOperatorId = resolver.parseHeader(
                    inputMessage.getHeaders().getFirst(OperatorIdentityResolver.HEADER));
            Long operatorId = resolver.resolve(headerOperatorId, request.operatorId());
            RequestAttributes attributes = RequestContextHolder.getRequestAttributes();
            if (attributes != null) {
                attributes.setAttribute(OperatorIdentityResolver.ATTRIBUTE, operatorId,
                        RequestAttributes.SCOPE_REQUEST);
            }
        }
        return body;
    }
}
