/** 模块说明：流程定义版本差异对比服务（变量集合、节点类型、审批策略、汇聚拓扑与表单绑定）。 */
package com.workflow.definition.upgrade;

import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.definition.upgrade.DefinitionUpgradeModels.DefinitionDiffReport;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.runtime.node.RouteTableReader;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** 纯只读版本差异分析服务：对比同一流程 Key 的两个已发布版本。 */
public class DefinitionVersionDiffService {
    private final ProcessDefinitionRepository definitionRepository;
    private final JsonDefinitionCompiler compiler;

    public DefinitionVersionDiffService(ProcessDefinitionRepository definitionRepository,
                                        JsonDefinitionCompiler compiler) {
        this.definitionRepository = definitionRepository;
        this.compiler = compiler;
    }

    /** 方法说明：对比 sourceDefId 与 targetDefId 的结构、变量与表单绑定差异。 */
    public DefinitionDiffReport diff(Long sourceDefId, Long targetDefId) {
        if (sourceDefId == null || targetDefId == null) {
            throw new IllegalArgumentException("sourceDefId 和 targetDefId 不能为空");
        }
        ProcessDefinitionEntity source = definitionRepository.findById(sourceDefId)
                .orElseThrow(() -> new IllegalArgumentException("Process definition not found: " + sourceDefId));
        ProcessDefinitionEntity target = definitionRepository.findById(targetDefId)
                .orElseThrow(() -> new IllegalArgumentException("Process definition not found: " + targetDefId));
        if (!Objects.equals(source.getKeyName(), target.getKeyName())) {
            throw new IllegalArgumentException("仅允许对比同一流程 Key 的不同版本: "
                    + source.getKeyName() + " vs " + target.getKeyName());
        }
        CompiledDefinition srcCompiled = compiler.compileArtifacts(source.getDefinitionJson());
        CompiledDefinition tgtCompiled = compiler.compileArtifacts(target.getDefinitionJson());

        Set<String> srcPaths = srcCompiled.usedVariablePaths();
        Set<String> tgtPaths = tgtCompiled.usedVariablePaths();
        List<String> addedPaths = sortedDiff(tgtPaths, srcPaths);
        List<String> removedPaths = sortedDiff(srcPaths, tgtPaths);
        List<String> addedRoots = sortedDiff(tgtCompiled.usedVariableRoots(), srcCompiled.usedVariableRoots());

        Set<String> srcNodes = srcCompiled.graph().nodes().keySet();
        Set<String> tgtNodes = tgtCompiled.graph().nodes().keySet();
        List<String> addedNodes = sortedDiff(tgtNodes, srcNodes);
        List<String> removedNodes = sortedDiff(srcNodes, tgtNodes);

        List<String> typeChanged = new ArrayList<>();
        List<String> strategyChanged = new ArrayList<>();
        List<String> joinChanged = new ArrayList<>();
        List<String> warnings = new ArrayList<>();

        for (String nodeKey : srcNodes) {
            if (!tgtNodes.contains(nodeKey)) {
                warnings.add("移除节点 " + nodeKey + "：停留在或引用该节点的在途实例将无法升级");
                continue;
            }
            ExecutionGraphNode sNode = srcCompiled.graph().nodes().get(nodeKey);
            ExecutionGraphNode tNode = tgtCompiled.graph().nodes().get(nodeKey);
            if (sNode.nodeType() != tNode.nodeType()) {
                typeChanged.add(nodeKey);
                warnings.add("节点类型变更 " + nodeKey + ": " + sNode.nodeType() + " → " + tNode.nodeType());
            } else {
                if (sNode.signStrategyType() != tNode.signStrategyType()
                        || Double.compare(sNode.percentageThreshold(), tNode.percentageThreshold()) != 0) {
                    strategyChanged.add(nodeKey);
                    warnings.add("审批节点策略/阈值变更 " + nodeKey);
                }
                JoinDependency sJoin = srcCompiled.joinDependencies().get(nodeKey);
                JoinDependency tJoin = tgtCompiled.joinDependencies().get(nodeKey);
                Set<String> sOut = outgoingTargets(srcCompiled, nodeKey);
                Set<String> tOut = outgoingTargets(tgtCompiled, nodeKey);
                boolean joinMetaChanged = !Objects.equals(sJoin, tJoin);
                boolean forkOutChanged = (sNode.nodeType().name().contains("GATEWAY") && !sOut.equals(tOut));
                if (joinMetaChanged || forkOutChanged) {
                    joinChanged.add(nodeKey);
                    if (joinMetaChanged) {
                        warnings.add("汇聚依赖变更 " + nodeKey + "：未收敛实例将被拒绝升级");
                    }
                }
            }
        }

        var sf = srcCompiled.formBinding();
        var tf = tgtCompiled.formBinding();
        boolean formChanged = !Objects.equals(sf.startFormKey(), tf.startFormKey())
                || !Objects.equals(sf.startFormVersion(), tf.startFormVersion());
        if (formChanged) {
            warnings.add("绑定表单变更: " + fmtForm(sf.startFormKey(), sf.startFormVersion())
                    + " → " + fmtForm(tf.startFormKey(), tf.startFormVersion()));
        }

        return new DefinitionDiffReport(
                source.getKeyName(),
                source.getId(), source.getVersion(),
                target.getId(), target.getVersion(),
                addedPaths, removedPaths, addedRoots,
                addedNodes, removedNodes,
                typeChanged, strategyChanged, joinChanged,
                formChanged, sf.startFormKey(), sf.startFormVersion(),
                tf.startFormKey(), tf.startFormVersion(),
                warnings);
    }

    private static List<String> sortedDiff(Set<String> a, Set<String> b) {
        Set<String> out = new LinkedHashSet<>(a);
        out.removeAll(b);
        return out.stream().sorted().toList();
    }

    private static Set<String> outgoingTargets(CompiledDefinition compiled, String nodeKey) {
        return RouteTableReader.outgoing(nodeKey, compiled.routeTable()).stream()
                .map(Edge::targetNodeKey)
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private static String fmtForm(String key, Integer version) {
        if (key == null || key.isBlank()) {
            return "(无)";
        }
        return key + (version == null ? "" : " v" + version);
    }
}
