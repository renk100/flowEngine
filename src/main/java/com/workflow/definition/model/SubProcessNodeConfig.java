/** 模块说明：定义独立实例子流程节点（Instance Mode）的编译期配置。 */
package com.workflow.definition.model;

import com.workflow.common.enums.SubProcessCompletionCondition;
import com.workflow.common.enums.SubProcessErrorPolicy;

import java.util.List;

/**
 * SUBPROCESS 节点"独立实例模式"配置：静态 key 列表与动态解析器二选一或叠加，
 * 并携带完成条件、异常策略与变量回写配置。
 *
 * 概念说明：
 * - 兼容模式：节点只配置 subProcessStartNodeKey 时保持"内联片段"语义不变；
 *   配置本 config（keys 或 resolverName 任一非空）即进入独立实例模式；
 * - 静态：keys 在设计期写死，运行时直接启动；
 * - 动态：resolverName 指向 SubProcessResolverRegistry 中注册的 SPI，
 *   运行时按流程上下文解析目标 key 列表（可叠加静态 keys 作为兜底）。
 */
public record SubProcessNodeConfig(
        List<String> keys,
        String resolverName,
        SubProcessCompletionCondition completionCondition,
        int requiredCount,
        List<String> writebackVariables,
        SubProcessErrorPolicy onErrorPolicy,
        boolean cancelRemainingOnComplete,
        boolean waitForCompletion) {

    /** 方法说明：规范化默认值并复制集合字段，保证配置不可变。 */
    public SubProcessNodeConfig {
        keys = List.copyOf(keys == null ? List.of() : keys);
        writebackVariables = List.copyOf(writebackVariables == null ? List.of() : writebackVariables);
        completionCondition = completionCondition == null
                ? SubProcessCompletionCondition.ALL : completionCondition;
        onErrorPolicy = onErrorPolicy == null ? SubProcessErrorPolicy.WAIT : onErrorPolicy;
        if (requiredCount < 1) {
            requiredCount = 1;
        }
    }

    /** 兼容 7 参构造器：默认同步等待子流程完成（阻塞主流程）。 */
    public SubProcessNodeConfig(
            List<String> keys,
            String resolverName,
            SubProcessCompletionCondition completionCondition,
            int requiredCount,
            List<String> writebackVariables,
            SubProcessErrorPolicy onErrorPolicy,
            boolean cancelRemainingOnComplete) {
        this(keys, resolverName, completionCondition, requiredCount, writebackVariables,
                onErrorPolicy, cancelRemainingOnComplete, true);
    }

    /** 兼容 6 参构造器：默认达标放行后自动取消剩余未完成子流程，且同步等待子流程完成。 */
    public SubProcessNodeConfig(
            List<String> keys,
            String resolverName,
            SubProcessCompletionCondition completionCondition,
            int requiredCount,
            List<String> writebackVariables,
            SubProcessErrorPolicy onErrorPolicy) {
        this(keys, resolverName, completionCondition, requiredCount, writebackVariables, onErrorPolicy, true, true);
    }

    /** 方法说明：判断节点是否启用独立实例模式（静态 key 或动态解析器任一非空）。 */
    public boolean isInstanceMode() {
        return !keys.isEmpty() || (resolverName != null && !resolverName.isBlank());
    }

    /** 方法说明：是否纯静态解析（未配置动态解析器）。 */
    public boolean isStatic() {
        return resolverName == null || resolverName.isBlank();
    }

    /** 方法说明：创建全部默认值的空配置（非实例模式）。 */
    public static SubProcessNodeConfig empty() {
        return new SubProcessNodeConfig(List.of(), null,
                SubProcessCompletionCondition.ALL, 1, List.of(), SubProcessErrorPolicy.WAIT, true, true);
    }
}