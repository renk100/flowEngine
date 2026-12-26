/** 模块说明：验证 AutomaticHandlerRegistry 的 Bean / Java SPI / 白名单 Class 解析与安全 fail-closed 边界。 */
package com.workflow.runtime.node;

import com.workflow.common.enums.AutomaticHandlerMode;
import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.AutomaticNodeConfig;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AutomaticHandlerRegistryTest {

    /** 方法说明：用于 CLASS 模式测试的合法公开无参自定义处理器。 */
    public static class CustomPublicJavaTask implements JavaTaskHandler {
        @Override
        public JavaTaskResult execute(JavaTaskContext context) {
            return JavaTaskResult.withVariables(Map.of("custom", true), "自定义类执行成功");
        }
    }

    /** 方法说明：仅支持 SCRIPT 节点的受限处理器，用于验证节点类型约束。 */
    public static class ScriptOnlyHandler implements JavaTaskHandler {
        @Override
        public Set<NodeType> supportedNodeTypes() {
            return Set.of(NodeType.SCRIPT);
        }

        @Override
        public JavaTaskResult execute(JavaTaskContext context) {
            return JavaTaskResult.ok();
        }
    }

    /** 方法说明：缺少无参构造器的处理器，用于验证 CLASS 模式 fail-closed 拒绝。 */
    public static class NoDefaultCtorHandler implements JavaTaskHandler {
        public NoDefaultCtorHandler(String required) {
        }

        @Override
        public JavaTaskResult execute(JavaTaskContext context) {
            return JavaTaskResult.ok();
        }
    }

    /** 方法说明：未实现任何处理器接口的普通公开类，用于验证安全拒绝。 */
    public static class PlainPojo {
        public PlainPojo() {
        }
    }

    @Test
    /** 方法说明：通过 createWithDiscovery 同时自动发现 Spring Bean 与 META-INF/services Java SPI，并输出元数据清单。 */
    void discoversBeansAndServiceLoaderSpiAndListsDescriptors() {
        JavaTaskHandler beanHandler = new JavaTaskHandler() {
            @Override
            public String description() {
                return "折扣计算 Bean";
            }

            @Override
            public JavaTaskResult execute(JavaTaskContext context) {
                return JavaTaskResult.ok("bean-ok");
            }
        };
        AutomaticHandlerRegistry registry = AutomaticHandlerRegistry.createWithDiscovery(
                Map.of(),
                Map.of("discountBean", beanHandler),
                List.of("com.workflow.runtime.node."),
                Thread.currentThread().getContextClassLoader());

        // BEAN 模式命中 Spring Bean
        var resolvedBean = registry.resolve("script1", NodeType.SCRIPT,
                new AutomaticNodeConfig(AutomaticHandlerMode.BEAN, "discountBean", Map.of()));
        assertEquals("BEAN", resolvedBean.source());
        assertSame(beanHandler, resolvedBean.javaTaskHandler());

        // SPI 模式命中 ServiceLoader 加载的 TestSpiJavaTaskHandler
        var resolvedSpi = registry.resolve("script2", NodeType.SCRIPT,
                new AutomaticNodeConfig(AutomaticHandlerMode.SPI, "testSpiCalculator", Map.of()));
        assertEquals("SPI", resolvedSpi.source());
        assertEquals(TestSpiJavaTaskHandler.class, resolvedSpi.javaTaskHandler().getClass());

        // AUTO 模式按 Bean -> SPI 顺序自动匹配，并可在 listDescriptors 中查到两者
        var resolvedAuto = registry.resolve("script3", NodeType.SCRIPT,
                new AutomaticNodeConfig(AutomaticHandlerMode.AUTO, "testSpiCalculator", Map.of()));
        assertEquals("SPI", resolvedAuto.source());

        List<AutomaticHandlerDescriptor> descriptors = registry.listDescriptors();
        assertTrue(descriptors.stream().anyMatch(d -> "BEAN".equals(d.source()) && "discountBean".equals(d.name())));
        assertTrue(descriptors.stream().anyMatch(d -> "SPI".equals(d.source()) && "testSpiCalculator".equals(d.name())));
    }

    @Test
    /** 方法说明：CLASS 模式在白名单内可实例化并缓存单例，空白名单/越权包/系统包/非法接口/缺无参构造均 fail-closed 拒绝。 */
    void enforcesStrictFailClosedSecurityForClassMode() {
        // 1. 默认空白名单：拒绝 CLASS 加载
        AutomaticHandlerRegistry closedRegistry = new AutomaticHandlerRegistry();
        assertThrows(IllegalStateException.class, () -> closedRegistry.resolve(
                "s1", NodeType.SCRIPT,
                new AutomaticNodeConfig(AutomaticHandlerMode.CLASS, CustomPublicJavaTask.class.getName(), Map.of())));

        // 2. 配置白名单后，包内合法类可实例化并命中缓存（同一实例引用）
        AutomaticHandlerRegistry allowedRegistry = new AutomaticHandlerRegistry(
                List.of("com.workflow.runtime.node.", "java.lang."));
        assertEquals(List.of("com.workflow.runtime.node."), allowedRegistry.allowedClassPackages(),
                "系统危险包前缀即使被误配进白名单也必须自动过滤");

        var first = allowedRegistry.resolve("s1", NodeType.SCRIPT,
                new AutomaticNodeConfig(AutomaticHandlerMode.CLASS, CustomPublicJavaTask.class.getName(), Map.of()));
        var second = allowedRegistry.resolve("s1", NodeType.SCRIPT,
                new AutomaticNodeConfig(AutomaticHandlerMode.CLASS, CustomPublicJavaTask.class.getName(), Map.of()));
        assertEquals("CLASS", first.source());
        assertSame(first.javaTaskHandler(), second.javaTaskHandler(), "同一类名应命中单例缓存");

        // 3. 系统包前缀拒绝
        assertThrows(IllegalArgumentException.class, () -> allowedRegistry.resolve(
                "s2", NodeType.SCRIPT,
                new AutomaticNodeConfig(AutomaticHandlerMode.CLASS, "java.lang.Runtime", Map.of())));

        // 4. 非白名单包拒绝
        assertThrows(IllegalStateException.class, () -> allowedRegistry.resolve(
                "s3", NodeType.SCRIPT,
                new AutomaticNodeConfig(AutomaticHandlerMode.CLASS, "com.other.evil.Handler", Map.of())));

        // 5. 未实现目标接口拒绝
        assertThrows(IllegalStateException.class, () -> allowedRegistry.resolve(
                "s4", NodeType.SCRIPT,
                new AutomaticNodeConfig(AutomaticHandlerMode.CLASS, PlainPojo.class.getName(), Map.of())));

        // 6. 缺少 public 无参构造拒绝
        assertThrows(IllegalStateException.class, () -> allowedRegistry.resolve(
                "s5", NodeType.SCRIPT,
                new AutomaticNodeConfig(AutomaticHandlerMode.CLASS, NoDefaultCtorHandler.class.getName(), Map.of())));

        // 7. 处理器不支持当前节点类型时拒绝
        assertThrows(IllegalStateException.class, () -> allowedRegistry.resolve(
                "svc1", NodeType.SERVICE_TASK,
                new AutomaticNodeConfig(AutomaticHandlerMode.CLASS, ScriptOnlyHandler.class.getName(), Map.of())));
    }
}
