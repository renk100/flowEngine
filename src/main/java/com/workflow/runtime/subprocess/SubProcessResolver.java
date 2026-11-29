/** 模块说明：定义子流程目标解析 SPI 接口。 */
package com.workflow.runtime.subprocess;

import java.util.List;

/**
 * 动态子流程解析器 SPI：父流程到达子流程节点时，根据当前流程上下文（变量、租户、
 * 业务类型等）计算出实际启动的子流程流程 key 列表（0~N 个）。
 *
 * 概念说明：
 * - 静态场景不配置 resolver，直接使用节点上的 subProcessKeys 配置值；
 * - 动态场景由业务方实现本接口并按 bean 名注册进 SubProcessResolverRegistry，
 *   节点配置 subProcessResolver = bean 名即可在运行时动态解析目标；
 * - 返回空列表表示本次不启动子流程（父流程直接继续向后流转）。
 */
@FunctionalInterface
public interface SubProcessResolver {

    /** 方法说明：按当前流程上下文解析目标子流程 key 列表，返回空列表表示不启动。 */
    List<String> resolve(SubProcessResolutionContext context);
}