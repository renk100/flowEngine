/** 模块说明：配置本地开发环境的跨域放行，允许 IDE 预览页（如 WebStorm 63342）调用后端 API。 */
package com.workflow.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Web MVC 跨域配置。
 *
 * 概念说明：static/index.html 用相对路径请求 API；页面经 IDE 内置服务器（WebStorm 63342、
 * VS Code Live Server 5500 等）打开时与后端 8080 不同源，浏览器会先发 OPTIONS 预检。
 * 这里放行本机所有开发端口，生产环境前端与后端同源部署，不受此配置影响。
 */
@Configuration
public class WebCorsConfig implements WebMvcConfigurer {

    /** 方法说明：放行本机开发端口的跨域请求，仅限本地调试来源。 */
    @Override
    public void addCorsMappings(CorsRegistry registry) {
        registry.addMapping("/api/**")
                .allowedOriginPatterns("http://localhost:*", "http://127.0.0.1:*")
                .allowedMethods("GET", "POST", "PUT", "DELETE", "OPTIONS")
                .allowedHeaders("*")
                .allowCredentials(false)
                .maxAge(3600);
    }
}