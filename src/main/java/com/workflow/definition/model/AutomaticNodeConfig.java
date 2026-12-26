/** 模块说明：定义自动节点（SCRIPT / SERVICE_TASK / TIMER）的不可变配置快照。 */
package com.workflow.definition.model;

import com.workflow.common.enums.AutomaticHandlerMode;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 编译后的自动节点扩展配置。
 *
 * <p>用于声明节点绑定的 Java Bean、Java SPI 或受控自定义 Java Class，以及可复用的静态参数映射
 * 与显式声明的读写变量清单（供 {@code USED_ONLY} 变量裁剪与表单命名冲突检测）。</p>
 */
public record AutomaticNodeConfig(
        AutomaticHandlerMode mode,
        String handler,
        Map<String, Object> params,
        List<String> reads,
        List<String> writes) {

    private static final AutomaticNodeConfig EMPTY =
            new AutomaticNodeConfig(AutomaticHandlerMode.AUTO, null, Map.of(), List.of(), List.of());

    /** 兼容 3 参构造器（未显式声明读写变量列表）。 */
    public AutomaticNodeConfig(AutomaticHandlerMode mode, String handler, Map<String, Object> params) {
        this(mode, handler, params, List.of(), List.of());
    }

    /** 方法说明：规范化绑定模式、处理器引用、静态参数及读写变量列表，确保编译制品不可变。 */
    public AutomaticNodeConfig {
        if (mode == null) {
            mode = AutomaticHandlerMode.AUTO;
        }
        handler = (handler == null || handler.isBlank()) ? null : handler.trim();
        if (params == null || params.isEmpty()) {
            params = Map.of();
        } else {
            params = Collections.unmodifiableMap(new LinkedHashMap<>(params));
        }
        reads = normalizeKeys(reads);
        writes = normalizeKeys(writes);
    }

    /** 方法说明：返回缺省空配置（AUTO 模式、无显式 handler、无静态参数）。 */
    public static AutomaticNodeConfig empty() {
        return EMPTY;
    }

    /** 方法说明：判断是否显式配置了绑定模式、处理器引用、静态参数或读写变量声明。 */
    public boolean isConfigured() {
        return mode != AutomaticHandlerMode.AUTO || handler != null || !params.isEmpty()
                || !reads.isEmpty() || !writes.isEmpty();
    }

    private static List<String> normalizeKeys(List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        return raw.stream()
                .filter(s -> s != null && !s.isBlank())
                .map(String::trim)
                .distinct()
                .toList();
    }
}
