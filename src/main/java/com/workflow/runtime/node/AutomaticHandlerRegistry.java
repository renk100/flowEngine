/** 模块说明：统一管理自动节点的 Spring Bean、Java SPI 与白名单自定义 Java Class 处理器。 */
package com.workflow.runtime.node;

import com.workflow.common.enums.AutomaticHandlerMode;
import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.AutomaticNodeConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * 自动节点 Java 处理器注册与受控解析中心。
 *
 * <p>设计原则：</p>
 * <ul>
 *   <li><b>向后兼容</b>：保留对原有 {@link AutomaticNodeHandler} 及按 {@code nodeDefKey} 查找的完整支持；</li>
 *   <li><b>多来源清晰隔离</b>：分别维护 Spring Bean 对象、Java {@link ServiceLoader} SPI、编程注册处理器以及受控 {@code CLASS} 实例缓存；</li>
 *   <li><b>安全 Fail-Closed</b>：{@code CLASS} 模式默认关闭（空白名单拒绝），开启后仍强制禁止加载 JDK/Spring 危险包前缀，且必须实现指定接口并具备 public 无参构造器。</li>
 * </ul>
 */
public class AutomaticHandlerRegistry {
    private static final Logger log = LoggerFactory.getLogger(AutomaticHandlerRegistry.class);

    /** 合法 Java 全限定类名格式（含嵌套类 $）。 */
    private static final Pattern VALID_CLASS_NAME =
            Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]*(\\.[a-zA-Z_][a-zA-Z0-9_$]*)+$");

    /** 即使白名单配置失误也绝不允许反射实例化的系统/框架包前缀。 */
    private static final List<String> FORBIDDEN_CLASS_PREFIXES = List.of(
            "java.",
            "javax.",
            "jakarta.",
            "sun.",
            "com.sun.",
            "jdk.",
            "org.springframework.");

    private final Map<String, RegisteredEntry> beanHandlers = new ConcurrentHashMap<>();
    private final Map<String, RegisteredEntry> spiHandlers = new ConcurrentHashMap<>();
    private final Map<String, RegisteredEntry> manualHandlers = new ConcurrentHashMap<>();
    private final Map<String, RegisteredEntry> classCache = new ConcurrentHashMap<>();
    private final List<String> allowedClassPackages;

    /** 内部封装：统一持有低层 AutomaticNodeHandler 或业务级 JavaTaskHandler。 */
    public record ResolvedHandler(
            String resolvedName,
            String source,
            AutomaticNodeHandler lowLevelHandler,
            JavaTaskHandler javaTaskHandler) {
        public boolean isJavaTask() {
            return javaTaskHandler != null;
        }
    }

    private record RegisteredEntry(
            String name,
            String source,
            AutomaticNodeHandler lowLevelHandler,
            JavaTaskHandler javaTaskHandler,
            String className,
            String description,
            Set<NodeType> supportedNodeTypes) {

        ResolvedHandler toResolved() {
            return new ResolvedHandler(name, source, lowLevelHandler, javaTaskHandler);
        }

        AutomaticHandlerDescriptor toDescriptor() {
            return new AutomaticHandlerDescriptor(
                    name,
                    source,
                    javaTaskHandler != null ? "JAVA_TASK" : "LOW_LEVEL",
                    className,
                    description == null ? "" : description,
                    supportedNodeTypes.stream().map(NodeType::name).sorted().toList());
        }
    }

    /** 方法说明：构造空注册中心（不启用 ServiceLoader、不开放 CLASS 反射加载）。 */
    public AutomaticHandlerRegistry() {
        this(List.of());
    }

    /** 方法说明：构造指定 CLASS 包前缀白名单的注册中心。 */
    public AutomaticHandlerRegistry(List<String> allowedClassPackages) {
        this.allowedClassPackages = normalizeAllowedPackages(allowedClassPackages);
    }

    /** 方法说明：从旧式 Map 快速构建兼容注册中心（不触发 ServiceLoader，保持单测隔离）。 */
    public static AutomaticHandlerRegistry fromLegacyHandlers(Map<String, AutomaticNodeHandler> handlers) {
        AutomaticHandlerRegistry registry = new AutomaticHandlerRegistry(List.of());
        if (handlers != null) {
            handlers.forEach(registry::registerManualLowLevel);
        }
        return registry;
    }

    /**
     * 方法说明：创建生产默认注册中心——汇聚 Spring Bean、Java ServiceLoader SPI 与 CLASS 包白名单。
     */
    public static AutomaticHandlerRegistry createWithDiscovery(
            Map<String, AutomaticNodeHandler> lowLevelBeans,
            Map<String, JavaTaskHandler> javaTaskBeans,
            List<String> allowedClassPackages,
            ClassLoader spiClassLoader) {
        AutomaticHandlerRegistry registry = new AutomaticHandlerRegistry(allowedClassPackages);
        if (lowLevelBeans != null) {
            lowLevelBeans.forEach(registry::registerLowLevelBean);
        }
        if (javaTaskBeans != null) {
            javaTaskBeans.forEach(registry::registerJavaTaskBean);
        }
        registry.loadServiceLoaderProviders(spiClassLoader);
        log.info("自动节点处理器注册中心初始化完成 beans={} spi={} allowedClassPackages={}",
                registry.beanHandlers.size(), registry.spiHandlers.size(), registry.allowedClassPackages);
        return registry;
    }

    /** 方法说明：注册低层 AutomaticNodeHandler Spring Bean。 */
    public void registerLowLevelBean(String beanName, AutomaticNodeHandler handler) {
        registerEntry(beanHandlers, beanName, "BEAN", handler, null);
    }

    /** 方法说明：注册业务级 JavaTaskHandler Spring Bean。 */
    public void registerJavaTaskBean(String beanName, JavaTaskHandler handler) {
        registerEntry(beanHandlers, beanName, "BEAN", null, handler);
    }

    /** 方法说明：编程式注册低层处理器（兼容旧 Map 构造与测试注入）。 */
    public void registerManualLowLevel(String name, AutomaticNodeHandler handler) {
        registerEntry(manualHandlers, name, "MANUAL", handler, null);
    }

    /** 方法说明：编程式注册业务级处理器（供测试或非 Spring 嵌入场景使用）。 */
    public void registerManualJavaTask(String name, JavaTaskHandler handler) {
        registerEntry(manualHandlers, name, "MANUAL", null, handler);
    }

    /** 方法说明：通过标准 Java ServiceLoader 发现 classpath 下的 SPI 实现。 */
    public void loadServiceLoaderProviders(ClassLoader classLoader) {
        ClassLoader loader = classLoader != null ? classLoader : Thread.currentThread().getContextClassLoader();
        for (JavaTaskHandler provider : ServiceLoader.load(JavaTaskHandler.class, loader)) {
            String spiName = normalizeHandlerName(provider.name(), provider.getClass().getSimpleName());
            registerEntry(spiHandlers, spiName, "SPI", null, provider);
            // 同时允许按实现类全限定名在 SPI 模式下定位，避免同名冲突无法区分
            String fqcn = provider.getClass().getName();
            if (!fqcn.equals(spiName)) {
                spiHandlers.putIfAbsent(fqcn, entryFor(spiName, "SPI", null, provider));
            }
        }
        for (AutomaticNodeHandler provider : ServiceLoader.load(AutomaticNodeHandler.class, loader)) {
            String spiName = provider.getClass().getSimpleName();
            registerEntry(spiHandlers, spiName, "SPI", provider, null);
            String fqcn = provider.getClass().getName();
            if (!fqcn.equals(spiName)) {
                spiHandlers.putIfAbsent(fqcn, entryFor(spiName, "SPI", provider, null));
            }
        }
    }

    /** 方法说明：按节点定义配置与绑定模式解析处理器；未找到、类型不匹配或越权类名均 fail-closed 抛错。 */
    public ResolvedHandler resolve(String nodeDefKey, NodeType nodeType, AutomaticNodeConfig config) {
        AutomaticNodeConfig effective = config == null ? AutomaticNodeConfig.empty() : config;
        AutomaticHandlerMode mode = effective.mode();
        String ref = effective.handler();

        RegisteredEntry entry = switch (mode) {
            case BEAN -> {
                requireHandlerRef(mode, ref, nodeDefKey);
                yield beanHandlers.get(ref);
            }
            case SPI -> {
                requireHandlerRef(mode, ref, nodeDefKey);
                yield spiHandlers.get(ref);
            }
            case CLASS -> {
                requireHandlerRef(mode, ref, nodeDefKey);
                yield resolveOrLoadClass(ref, nodeDefKey);
            }
            case AUTO -> resolveAuto(nodeDefKey, ref);
        };

        if (entry == null) {
            throw new IllegalStateException("No idempotent handler registered for automatic node="
                    + nodeDefKey + " type=" + nodeType
                    + (ref != null ? " mode=" + mode + " handler=" + ref : ""));
        }
        if (nodeType != null && !entry.supportedNodeTypes().contains(nodeType)) {
            throw new IllegalStateException("Handler " + entry.name() + " (" + entry.className()
                    + ") does not support nodeType=" + nodeType + " at node=" + nodeDefKey);
        }
        return entry.toResolved();
    }

    /** 方法说明：返回全部已发现的处理器元数据（按来源与名称排序，去重同实现类 FQCN 别名），供前端设计器与诊断使用。 */
    public List<AutomaticHandlerDescriptor> listDescriptors() {
        Map<String, AutomaticHandlerDescriptor> unique = new LinkedHashMap<>();
        List<RegisteredEntry> all = new ArrayList<>();
        all.addAll(beanHandlers.values());
        all.addAll(spiHandlers.values());
        all.addAll(manualHandlers.values());
        all.sort(Comparator.comparing(RegisteredEntry::source).thenComparing(RegisteredEntry::name));
        for (RegisteredEntry entry : all) {
            String dedupKey = entry.source() + ":" + entry.name() + ":" + entry.className();
            unique.putIfAbsent(dedupKey, entry.toDescriptor());
        }
        return List.copyOf(unique.values());
    }

    /** 方法说明：返回当前允许 CLASS 模式加载的包前缀白名单（空表示默认禁止反射加载）。 */
    public List<String> allowedClassPackages() {
        return allowedClassPackages;
    }

    /** 方法说明：校验自定义 Java 类名格式与系统危险包前缀（编译期与运行期共用）。 */
    public static void validateClassNameFormat(String className, String nodeKey) {
        if (className == null || className.isBlank()) {
            throw new IllegalArgumentException("handler class name is required at node: " + nodeKey);
        }
        String trimmed = className.trim();
        if (!VALID_CLASS_NAME.matcher(trimmed).matches()) {
            throw new IllegalArgumentException("invalid Java class name '" + trimmed + "' at node: " + nodeKey);
        }
        for (String forbidden : FORBIDDEN_CLASS_PREFIXES) {
            if (trimmed.startsWith(forbidden)) {
                throw new IllegalArgumentException(
                        "forbidden Java class package '" + trimmed + "' at node: " + nodeKey);
            }
        }
    }

    private RegisteredEntry resolveAuto(String nodeDefKey, String ref) {
        // 显式指定 handler 时按 Bean -> SPI -> 手动注册顺序查找；未指定时按 nodeDefKey 兼容旧模式
        String lookup = ref != null ? ref : nodeDefKey;
        if (lookup == null || lookup.isBlank()) {
            return null;
        }
        RegisteredEntry hit = beanHandlers.get(lookup);
        if (hit != null) {
            return hit;
        }
        hit = spiHandlers.get(lookup);
        if (hit != null) {
            return hit;
        }
        return manualHandlers.get(lookup);
    }

    private RegisteredEntry resolveOrLoadClass(String className, String nodeDefKey) {
        validateClassNameFormat(className, nodeDefKey);
        if (allowedClassPackages.isEmpty()) {
            throw new IllegalStateException(
                    "CLASS mode is disabled (workflow.automatic.allowed-class-packages is empty) for class="
                            + className + " at node=" + nodeDefKey);
        }
        boolean allowed = allowedClassPackages.stream().anyMatch(className::startsWith);
        if (!allowed) {
            throw new IllegalStateException(
                    "Java class '" + className + "' is outside allowed packages " + allowedClassPackages
                            + " at node=" + nodeDefKey);
        }
        return classCache.computeIfAbsent(className, fqcn -> instantiateAllowedClass(fqcn, nodeDefKey));
    }

    private RegisteredEntry instantiateAllowedClass(String className, String nodeDefKey) {
        try {
            ClassLoader loader = Thread.currentThread().getContextClassLoader();
            Class<?> clazz = Class.forName(className, false, loader);
            if (clazz.isInterface() || Modifier.isAbstract(clazz.getModifiers())
                    || !Modifier.isPublic(clazz.getModifiers())) {
                throw new IllegalStateException(
                        "Custom handler class must be a public concrete class: " + className + " at node=" + nodeDefKey);
            }
            boolean isJavaTask = JavaTaskHandler.class.isAssignableFrom(clazz);
            boolean isLowLevel = AutomaticNodeHandler.class.isAssignableFrom(clazz);
            if (!isJavaTask && !isLowLevel) {
                throw new IllegalStateException(
                        "Custom handler class must implement JavaTaskHandler or AutomaticNodeHandler: "
                                + className + " at node=" + nodeDefKey);
            }
            Constructor<?> ctor = clazz.getDeclaredConstructor();
            if (!Modifier.isPublic(ctor.getModifiers())) {
                throw new IllegalStateException(
                        "Custom handler class must declare a public no-arg constructor: " + className + " at node=" + nodeDefKey);
            }
            Object instance = ctor.newInstance();
            if (isJavaTask) {
                return entryFor(className, "CLASS", null, (JavaTaskHandler) instance);
            }
            return entryFor(className, "CLASS", (AutomaticNodeHandler) instance, null);
        } catch (IllegalStateException ex) {
            throw ex;
        } catch (ClassNotFoundException ex) {
            throw new IllegalStateException("Custom handler class not found: " + className + " at node=" + nodeDefKey, ex);
        } catch (NoSuchMethodException ex) {
            throw new IllegalStateException(
                    "Custom handler class missing public no-arg constructor: " + className + " at node=" + nodeDefKey, ex);
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException(
                    "Failed to instantiate custom handler class: " + className + " at node=" + nodeDefKey, ex);
        }
    }

    private static void requireHandlerRef(AutomaticHandlerMode mode, String ref, String nodeDefKey) {
        if (ref == null || ref.isBlank()) {
            throw new IllegalStateException(
                    "Automatic node handler reference is required for mode=" + mode + " at node=" + nodeDefKey);
        }
    }

    private static void registerEntry(Map<String, RegisteredEntry> target,
                                      String name,
                                      String source,
                                      AutomaticNodeHandler lowLevel,
                                      JavaTaskHandler javaTask) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("handler name is required");
        }
        if (lowLevel == null && javaTask == null) {
            throw new IllegalArgumentException("handler implementation is required for " + name);
        }
        target.put(name.trim(), entryFor(name.trim(), source, lowLevel, javaTask));
    }

    private static RegisteredEntry entryFor(String name,
                                            String source,
                                            AutomaticNodeHandler lowLevel,
                                            JavaTaskHandler javaTask) {
        if (javaTask != null) {
            Set<NodeType> types = javaTask.supportedNodeTypes() == null || javaTask.supportedNodeTypes().isEmpty()
                    ? JavaTaskHandler.DEFAULT_SUPPORTED_TYPES
                    : Set.copyOf(javaTask.supportedNodeTypes());
            return new RegisteredEntry(
                    name,
                    source,
                    null,
                    javaTask,
                    javaTask.getClass().getName(),
                    Objects.toString(javaTask.description(), ""),
                    types);
        }
        return new RegisteredEntry(
                name,
                source,
                lowLevel,
                null,
                lowLevel.getClass().getName(),
                "",
                JavaTaskHandler.DEFAULT_SUPPORTED_TYPES);
    }

    private static String normalizeHandlerName(String raw, String fallback) {
        return (raw == null || raw.isBlank()) ? fallback : raw.trim();
    }

    private static List<String> normalizeAllowedPackages(List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        for (String item : raw) {
            if (item == null) {
                continue;
            }
            for (String token : item.split(",")) {
                String prefix = token.trim();
                if (prefix.isEmpty()) {
                    continue;
                }
                final String normalized = prefix.endsWith(".") ? prefix : prefix + ".";
                boolean forbidden = FORBIDDEN_CLASS_PREFIXES.stream()
                        .anyMatch(f -> normalized.startsWith(f) || f.startsWith(normalized));
                if (!forbidden && !out.contains(normalized)) {
                    out.add(normalized);
                }
            }
        }
        return List.copyOf(out);
    }
}
