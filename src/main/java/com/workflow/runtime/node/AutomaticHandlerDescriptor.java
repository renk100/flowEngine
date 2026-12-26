/** 模块说明：描述已注册自动节点 Java 处理器的只读元数据，供设计器下拉与诊断接口返回。 */
package com.workflow.runtime.node;

import java.util.List;

/**
 * 自动节点处理器元数据视图。
 *
 * @param name 注册名称（Bean 名、SPI 名称或节点 Key）
 * @param source 来源：BEAN / SPI / MANUAL
 * @param interfaceType 接口层级：JAVA_TASK（业务级）或 LOW_LEVEL（底层 AutomaticNodeHandler）
 * @param className 实现类全限定名
 * @param description 说明文案
 * @param supportedNodeTypes 支持绑定的节点类型列表
 */
public record AutomaticHandlerDescriptor(
        String name,
        String source,
        String interfaceType,
        String className,
        String description,
        List<String> supportedNodeTypes) {

    /** 方法说明：确保支持的节点类型集合不可变。 */
    public AutomaticHandlerDescriptor {
        supportedNodeTypes = List.copyOf(supportedNodeTypes == null ? List.of() : supportedNodeTypes);
    }
}
