/** 模块说明：注册操作人参数解析器等 Web MVC 基础设施。 */
package com.workflow.config;

import com.workflow.api.security.OperatorIdArgumentResolver;
import com.workflow.api.security.OperatorIdentityResolver;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.util.List;

/**
 * Web MVC 参数解析配置。
 */
@Configuration
public class WebMvcSecurityConfig implements WebMvcConfigurer {
    private final OperatorIdentityResolver operatorIdentityResolver;

    /** 方法说明：注入统一操作人解析器。 */
    public WebMvcSecurityConfig(OperatorIdentityResolver operatorIdentityResolver) {
        this.operatorIdentityResolver = operatorIdentityResolver;
    }

    @Override
    /** 方法说明：注册 {@code @OperatorId} 参数解析器。 */
    public void addArgumentResolvers(List<HandlerMethodArgumentResolver> resolvers) {
        resolvers.add(new OperatorIdArgumentResolver(operatorIdentityResolver));
    }
}
