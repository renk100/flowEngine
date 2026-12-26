/** 模块说明：定义面向业务开发的自动节点 Java SPI / Bean / 自定义类扩展接口。 */
package com.workflow.runtime.node;

import com.workflow.common.enums.NodeType;

import java.util.Set;

/**
 * 业务级 Java 自动节点处理器接口（推荐扩展入口）。
 *
 * <p>支持三种接入方式：</p>
 * <ol>
 *   <li><b>Spring Bean 对象（BEAN）</b>：标注 {@code @Component("myHandler")} 实现本接口，自动注册并可注入业务 Service；</li>
 *   <li><b>Java SPI（SPI）</b>：在 {@code META-INF/services/com.workflow.runtime.node.JavaTaskHandler} 声明实现类，由 {@code ServiceLoader} 自动发现；</li>
 *   <li><b>自定义 Java Class（CLASS）</b>：具备 {@code public} 无参构造器且位于 {@code workflow.automatic.allowed-class-packages} 白名单包下，在流程定义按全限定名引用。</li>
 * </ol>
 *
 * <p>如需直接构造底层 {@code ChangeSet} 与多路 {@code KernelSignal}，请继续实现 {@link AutomaticNodeHandler}。</p>
 */
@FunctionalInterface
public interface JavaTaskHandler {

    /** 缺省支持的全部自动节点类型。 */
    Set<NodeType> DEFAULT_SUPPORTED_TYPES = Set.of(NodeType.SCRIPT, NodeType.SERVICE_TASK, NodeType.TIMER);

    /** 方法说明：执行自定义业务逻辑并返回待写入的流程变量与路由意图。 */
    JavaTaskResult execute(JavaTaskContext context);

    /** 方法说明：处理器逻辑名称（SPI 发现与诊断列表使用，缺省为类简单名）。 */
    default String name() {
        return getClass().getSimpleName();
    }

    /** 方法说明：处理器用途说明（在流程设计器下拉列表中展示）。 */
    default String description() {
        return "";
    }

    /** 方法说明：声明本处理器允许绑定的自动节点类型，缺省支持 SCRIPT / SERVICE_TASK / TIMER。 */
    default Set<NodeType> supportedNodeTypes() {
        return DEFAULT_SUPPORTED_TYPES;
    }

    /** 方法说明：声明处理器运行期会读取的流程变量路径（USED_ONLY 模式下合并入保留白名单）。 */
    default Set<String> declaredReads() {
        return Set.of();
    }

    /** 方法说明：声明处理器运行期会写入的流程变量名（USED_ONLY 模式下合并入保留白名单并参与命名冲突校验）。 */
    default Set<String> declaredWrites() {
        return Set.of();
    }
}
