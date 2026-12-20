/** 模块说明：定义多实例节点执行器 (MultiInstanceNodeExecutor)。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;
import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.runtime.model.ScopeType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/** 多实例节点执行器。共享模式从命令携带的编译定义读取 multiInstanceTargets。 */
public class MultiInstanceNodeExecutor implements NodeExecutor {
    private static final Logger log = LoggerFactory.getLogger(MultiInstanceNodeExecutor.class);
    private final List<String> instanceTargetNodeKeys;

    /** 方法说明：创建不持有任何流程定义配置的共享多实例运行时。 */
    public MultiInstanceNodeExecutor() {
        this.instanceTargetNodeKeys = List.of();
    }

    /** 方法说明：创建兼容旧调用、持有固定多实例目标列表的执行器。 */
    public MultiInstanceNodeExecutor(List<String> targets) {
        if (targets == null || targets.isEmpty()) throw new IllegalArgumentException("targets must not be empty");
        this.instanceTargetNodeKeys = List.copyOf(targets);
    }

    @Override
    /** 方法说明：执行多实例节点，把每个目标实例节点 fork 成 MULTI_INSTANCE scope 子 Token。
     *  核心逻辑：
     *  - 多实例 = 一份父定义按目标节点列表并发跑多个副本，每个副本是独立子 Token；
     *    用 MULTI_INSTANCE scope 区分于普通并行网关分支（便于实例终态/血缘判定）。
     *  - 目标列表从命令携带的编译定义现读（共享实例跨定义安全），构造器列表仅作兼容回退。 */
    public NodeExecutionResult execute(NodeExecutionCommand command) {
        String key = command.token().currentNodeKey();
        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(command.nodeState().getInstanceId());
        cs.setNodeId(command.nodeState().getNodeId());
        NodeDefinitionProvider p = command.nodeDefinitionProvider();
        int depth = p != null ? p.resolve(key).defaultChainDepth() : 0;
        List<String> targets = targetsFor(command);
        log.debug("多实例节点执行 instanceId={} nodeKey={} targets={}",
                command.nodeState().getInstanceId(), key, targets);
        // 空 ChangeSet + FORK：多实例不落业务变更，只派生 scope 子 Token 交给 Kernel 递归调度
        return new NodeExecutionResult(cs, List.of(KernelSignal.fork(
                targets, ScopeType.MULTI_INSTANCE, depth)));
    }

    /** 方法说明：命令携带定义时读取当前节点目标，禁止复用构造器中另一流程的目标集合。
     *  核心逻辑：目标列表是定义级数据，若复用共享实例的构造器列表会把流程 A 的
     *  多实例目标带到流程 B；因此命令有定义时一律从当前图节点取 multiInstanceTargets。 */
    private List<String> targetsFor(NodeExecutionCommand command) {
        CompiledDefinition definition = command.compiledDefinition();
        if (definition == null) return instanceTargetNodeKeys;
        ExecutionGraphNode node = definition.graph().node(command.token().currentNodeKey())
                .orElseThrow(() -> new IllegalStateException("Multi-instance node definition not found node="
                        + command.token().currentNodeKey()));
        if (node.nodeType() != NodeType.MULTI_INSTANCE || node.multiInstanceTargets().isEmpty()) {
            throw new IllegalStateException("Multi-instance targets missing node=" + node.nodeDefKey());
        }
        return node.multiInstanceTargets();
    }

    /** 方法说明：返回多实例分支使用的 Token 作用域类型。 */
    public ScopeType scopeType() { return ScopeType.MULTI_INSTANCE; }
    /** 方法说明：返回构造器配置的兼容多实例目标节点 key 列表。 */
    public List<String> instanceTargetNodeKeys() { return instanceTargetNodeKeys; }
}
