/** 模块说明：测试用 Java SPI / CLASS 自动节点处理器，验证 ServiceLoader 自动发现与反射实例化。 */
package com.workflow.runtime.node;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 标准测试用 {@link JavaTaskHandler}：同时用于验证 Java SPI 发现与 CLASS 模式实例化。
 */
public class TestSpiJavaTaskHandler implements JavaTaskHandler {

    @Override
    public String name() {
        return "testSpiCalculator";
    }

    @Override
    public String description() {
        return "测试用 Java SPI 计算处理器（根据静态参数 bonus 累加 base）";
    }

    @Override
    public JavaTaskResult execute(JavaTaskContext context) {
        int base = context.variable("base") instanceof Number n ? n.intValue() : 10;
        int bonus = context.param("bonus") instanceof Number n ? n.intValue() : 5;
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("spiResult", base + bonus);
        out.put("spiTenant", context.tenantId());
        return JavaTaskResult.withVariables(out, "SPI 计算完成");
    }
}
