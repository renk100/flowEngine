/** 模块说明：定义自动节点（SCRIPT / SERVICE_TASK / TIMER）的 Java 处理器绑定模式。 */
package com.workflow.common.enums;

/**
 * 自动节点处理器解析模式。
 *
 * <ul>
 *   <li>{@link #AUTO}：默认兼容模式。配置了 handler 时依次匹配已注册 Bean / SPI / 手动处理器；未配置时回落按节点 key 匹配。</li>
 *   <li>{@link #BEAN}：显式按 Spring Bean 名称或受控对象名解析。</li>
 *   <li>{@link #SPI}：显式按 Java {@code ServiceLoader} SPI 提供者名称解析。</li>
 *   <li>{@link #CLASS}：按自定义 Java 类全限定名受控实例化并缓存（必须通过包前缀白名单与接口契约校验）。</li>
 * </ul>
 */
public enum AutomaticHandlerMode {
    AUTO,
    BEAN,
    SPI,
    CLASS
}
