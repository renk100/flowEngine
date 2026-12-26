/** 模块说明：定义 Workflow Compiler 输出的不可变执行制品集合。 */
package com.workflow.definition.model;

import com.workflow.common.enums.TransitionMode;
import com.workflow.common.enums.VariableMode;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;


/**
 * 编译好的流程定义——部署时由 {@code JsonDefinitionCompiler} 编译 JSON 产出，
 * 注册进 {@code ProcessDefinitionRegistry}（Caffeine 缓存），运行时只读。
 *
 * <p>连线信息统一收敛到 {@link RouteTable}（nodeKey → 出线列表），不再有节点自带的
 * {@code autoTransitions}、定义级 {@code gatewayJumpTables}（静态复制品）与
 * {@code gatewayBranchTables}（变量条件）三份分散数据。</p>
 */
public record CompiledDefinition(
        /** 不可变执行图：nodeDefKey → ExecutionGraphNode（节点自身元数据：类型/签核策略/处理人/链深/超时等）。
         *  连线不在此，统一收在 routeTable；运行时按当前节点 key 查图拿节点定义。 */
        ExecutionGraph graph,
        /** 实例启动入口节点 key。start 节点所在处，实例发起的第一个 Token 落在它上面。 */
        String startNodeKey,
        /** 路由决策表：nodeKey → 出线列表（无条件线/REJECT 线/条件线）。
         *  所有 NodeExecutor（审批/网关/子流程…）的统一取线入口，替代旧的 autoTransitions / jumpTables / branchTables。 */
        RouteTable routeTable,
        /** 单例 Join 汇聚依赖：描述定义中"唯一"汇聚网关的入边配额。
         *  保留给老调用方；新代码优先用 joinDependencies 映射。 */
        JoinDependency joinDependency,
        /** 按节点 key 的 Join 汇聚依赖映射：joinNodeKey → JoinDependency（入边数=到达多少分支才汇聚）。
         *  支持定义内多个汇聚网关互不覆盖；GraphOptimizeStage 编译期按入边计算，运行时 Kernel.applyJoin 据此判定。 */
        Map<String, JoinDependency> joinDependencies,
        /** 从 start 出发可达的节点 key 集合（编译期静态可达性分析结果）。
         *  不可达死节点不进图；恢复/预注册/遍历时据此判断某节点是否属于本定义。 */
        Set<String> reachableNodeKeys,
        /** 编译流水线执行过的阶段名（Normalize → SemanticCheck → GraphOptimize），用于诊断/日志。 */
        List<String> stageNames,
        /** 节点能力表：nodeDefKey → 该节点支持的操作能力（approve/reject/transfer/add-sign/jump/…）。
         *  命令解析/权限判定时校验动作是否被定义允许。 */
        CapabilityTable capabilityTable,
        /** 隐式 END 节点 key（allowImplicitPassEnd=true 时编译器补的终点，或首个可达 END 按 key 序）。
         *  PASS 无出线时默认收敛到该终点；null 表示定义未启用隐式 END（编译期要求显式出口）。 */
        String implicitEndKey,
        /** 定义级流转模式：SYNC=整条自动链随命令同步原子提交（默认）；ASYNC=决策单元同步提交，
         *  下游自动链由异步驱动按段后台续跑。运行时（提交器）据此决定调度边界与提交粒度。 */
        TransitionMode transitionMode,
        /** 是否允许流程已完结（End/终态）后仍从末尾任务撤回复活实例，默认 false。 */
        boolean allowRecallAfterComplete,
        /** 变量保留策略：LENIENT（存量默认全收）/ USED_ONLY（仅保留静态分析引用与显式声明变量）。 */
        VariableMode variableMode,
        /** 显式声明需保留的变量路径（与静态分析并集生效）。 */
        Set<String> declaredVariables,
        /** 定义级变量默认值（供版本升级回填使用）。 */
        Map<String, Object> variableDefaults,
        /** 编译期静态分析得到的被引用完整路径集合（如 customer.level / items.amount）。 */
        Set<String> usedVariablePaths,
        /** 编译期静态分析得到的被引用根变量名集合。 */
        Set<String> usedVariableRoots,
        /** 流程级表单绑定（发起表单、标题模板、默认审批布局）。 */
        ProcessFormBinding formBinding) {

      /** 兼容 16 参构造函数（无表单绑定）。 */
      public CompiledDefinition(
              ExecutionGraph graph,
              String startNodeKey,
              RouteTable routeTable,
              JoinDependency joinDependency,
              Map<String, JoinDependency> joinDependencies,
              Set<String> reachableNodeKeys,
              List<String> stageNames,
              CapabilityTable capabilityTable,
              String implicitEndKey,
              TransitionMode transitionMode,
              boolean allowRecallAfterComplete,
              VariableMode variableMode,
              Set<String> declaredVariables,
              Map<String, Object> variableDefaults,
              Set<String> usedVariablePaths,
              Set<String> usedVariableRoots) {
          this(graph, startNodeKey, routeTable, joinDependency, joinDependencies,
                  reachableNodeKeys, stageNames, capabilityTable, implicitEndKey, transitionMode,
                  allowRecallAfterComplete, variableMode, declaredVariables, variableDefaults,
                  usedVariablePaths, usedVariableRoots, ProcessFormBinding.empty());
      }

      /** 兼容旧构造函数（无能力表，汇聚依赖映射由主汇聚字段推导，无隐式 END）。 */
      public CompiledDefinition(
              ExecutionGraph graph,
              String startNodeKey,
              RouteTable routeTable,
              JoinDependency joinDependency,
              Set<String> reachableNodeKeys,
              List<String> stageNames) {
          this(graph, startNodeKey, routeTable, joinDependency, null,
                  reachableNodeKeys, stageNames, CapabilityTable.empty(), null, TransitionMode.SYNC, false,
                  VariableMode.LENIENT, Set.of(), Map.of(), Set.of(), Set.of());
      }

      /** 兼容旧构造函数（未声明流转模式，默认同步，保持既有测试/扩展方调用不变）。 */
      public CompiledDefinition(
              ExecutionGraph graph,
              String startNodeKey,
              RouteTable routeTable,
              JoinDependency joinDependency,
              Map<String, JoinDependency> joinDependencies,
              Set<String> reachableNodeKeys,
              List<String> stageNames,
              CapabilityTable capabilityTable,
              String implicitEndKey) {
          this(graph, startNodeKey, routeTable, joinDependency, joinDependencies,
                  reachableNodeKeys, stageNames, capabilityTable, implicitEndKey, TransitionMode.SYNC, false,
                  VariableMode.LENIENT, Set.of(), Map.of(), Set.of(), Set.of());
      }

      /** 兼容旧构造函数（未声明终态撤回开关，默认 false）。 */
      public CompiledDefinition(
              ExecutionGraph graph,
              String startNodeKey,
              RouteTable routeTable,
              JoinDependency joinDependency,
              Map<String, JoinDependency> joinDependencies,
              Set<String> reachableNodeKeys,
              List<String> stageNames,
              CapabilityTable capabilityTable,
              String implicitEndKey,
              TransitionMode transitionMode) {
          this(graph, startNodeKey, routeTable, joinDependency, joinDependencies,
                  reachableNodeKeys, stageNames, capabilityTable, implicitEndKey, transitionMode, false,
                  VariableMode.LENIENT, Set.of(), Map.of(), Set.of(), Set.of());
      }

      /** 兼容 11 参构造函数（默认 LENIENT 变量模式）。 */
      public CompiledDefinition(
              ExecutionGraph graph,
              String startNodeKey,
              RouteTable routeTable,
              JoinDependency joinDependency,
              Map<String, JoinDependency> joinDependencies,
              Set<String> reachableNodeKeys,
              List<String> stageNames,
              CapabilityTable capabilityTable,
              String implicitEndKey,
              TransitionMode transitionMode,
              boolean allowRecallAfterComplete) {
          this(graph, startNodeKey, routeTable, joinDependency, joinDependencies,
                  reachableNodeKeys, stageNames, capabilityTable, implicitEndKey, transitionMode,
                  allowRecallAfterComplete, VariableMode.LENIENT, Set.of(), Map.of(), Set.of(), Set.of());
      }

    /** 方法说明：校验并复制所有集合类字段，避免编译产物被运行期修改。 */
    public CompiledDefinition {
        if (graph == null) {
            throw new IllegalArgumentException("graph is required");
        }
        if (startNodeKey == null || startNodeKey.isBlank()) {
            startNodeKey = !graph.nodes().isEmpty() ? graph.nodes().keySet().iterator().next() : null;
        }
        routeTable = routeTable == null ? RouteTable.empty() : routeTable;
        joinDependency = joinDependency == null ? JoinDependency.empty() : joinDependency;
        // 按节点 key 汇聚依赖映射：兼容旧字段，同时支持定义内多个汇聚网关互不覆盖
        joinDependencies = joinDependencies == null
                ? (joinDependency.requiredCount() > 0 && joinDependency.targetNodeKey() != null
                        ? Map.of(joinDependency.targetNodeKey(), joinDependency)
                        : Map.of())
                : joinDependencies.entrySet().stream()
                        .collect(Collectors.toUnmodifiableMap(
                                Map.Entry::getKey,
                                entry -> entry.getValue() == null ? JoinDependency.empty() : entry.getValue()));
         reachableNodeKeys = Set.copyOf(reachableNodeKeys == null ? Set.of() : reachableNodeKeys);
         stageNames = List.copyOf(stageNames == null ? List.of() : stageNames);
         capabilityTable = capabilityTable == null ? CapabilityTable.empty() : capabilityTable;
         transitionMode = transitionMode == null ? TransitionMode.SYNC : transitionMode;
         variableMode = variableMode == null ? VariableMode.LENIENT : variableMode;
         declaredVariables = Set.copyOf(declaredVariables == null ? Set.of() : declaredVariables);
         variableDefaults = (variableDefaults == null || variableDefaults.isEmpty())
                 ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(variableDefaults));
         usedVariablePaths = Set.copyOf(usedVariablePaths == null ? Set.of() : usedVariablePaths);
         usedVariableRoots = Set.copyOf(usedVariableRoots == null ? Set.of() : usedVariableRoots);
         if (formBinding == null) {
             formBinding = ProcessFormBinding.empty();
         }
     }
}
