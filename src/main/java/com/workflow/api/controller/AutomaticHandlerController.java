/** 模块说明：提供自动节点（SCRIPT / SERVICE_TASK / TIMER）已注册 Java SPI / Bean 处理器元数据查询接口。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.runtime.node.AutomaticHandlerDescriptor;
import com.workflow.runtime.node.AutomaticHandlerRegistry;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Objects;

/**
 * 自动节点 Java 处理器只读元数据接口，供流程设计器下拉选择与运维自检。
 */
@RestController
@RequestMapping("/api/v1/automatic-handlers")
public class AutomaticHandlerController {
    private final AutomaticHandlerRegistry registry;

    /** 方法说明：注入自动节点处理器注册中心。 */
    public AutomaticHandlerController(AutomaticHandlerRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry is required");
    }

    /** 自动节点处理器目录视图（仅暴露安全元数据，不含任何敏感配置）。 */
    public record AutomaticHandlerCatalog(
            List<AutomaticHandlerDescriptor> handlers,
            boolean classLoadingEnabled,
            List<String> allowedClassPackages) {
    }

    /** 方法说明：查询全部已注册的 Spring Bean 与 Java SPI 处理器列表及 CLASS 包白名单状态。 */
    @GetMapping
    public ApiResponse<AutomaticHandlerCatalog> list() {
        List<String> allowed = registry.allowedClassPackages();
        return ApiResponse.ok(new AutomaticHandlerCatalog(
                registry.listDescriptors(),
                !allowed.isEmpty(),
                allowed));
    }
}
