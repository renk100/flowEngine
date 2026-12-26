/**
 * 模块说明：实现将 JSON DSL 编译为不可变执行图的编译器。
 */
package com.workflow.definition.compiler;

import com.workflow.common.enums.AutomaticHandlerMode;
import com.workflow.common.enums.DesignationTriggerMode;
import com.workflow.common.enums.DesignationType;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.RecallStrategy;
import com.workflow.common.enums.ReturnAssigneeMode;
import com.workflow.common.enums.ReturnMode;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.TimeoutAction;
import com.workflow.definition.compiler.ast.DefinitionAst;
import com.workflow.definition.compiler.pipeline.CompilerPipeline;
import com.workflow.definition.model.AutomaticNodeConfig;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.DesignationRuleConfig;
import com.workflow.definition.model.FieldAccess;
import com.workflow.definition.model.NodeFormConfig;
import com.workflow.definition.model.ProcessFormBinding;
import com.workflow.definition.model.ReturnPolicyConfig;
import com.workflow.definition.model.TimeoutPolicy;
import com.workflow.definition.model.ExecutionGraph;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Locale;
import com.workflow.common.enums.SubProcessCompletionCondition;
import com.workflow.common.enums.SubProcessErrorPolicy;
import com.workflow.common.enums.EdgeTrigger;
import com.workflow.common.enums.TransitionMode;
import com.workflow.common.enums.VariableMode;
import com.workflow.definition.model.SubProcessNodeConfig;
import com.workflow.runtime.model.ForkGroupInfo;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;


/**
 * 将 JSON DSL 编译为不可变执行图的编译器。
 *
 * 依赖说明：
 * - 解析 JSON 中的 type 字段确定节点类型（START/END/APPROVAL/GATEWAY 等）。
 * - 审批节点必须有 strategy 字段（COUNTERSIGN/OR_SIGN/PERCENTAGE）。
 * - 网关节点通过 transitions 定义分支跳转。
 * - 子流程节点通过 subProcessStartNodeKey 引用子流程起始节点。
 * - 多实例节点通过 multiInstanceTargets 定义实例目标节点列表。
 */
public class JsonDefinitionCompiler {
    private static final Logger log = LoggerFactory.getLogger(JsonDefinitionCompiler.class);
    private final ObjectMapper objectMapper;
    private final CompilerPipeline compilerPipeline;

    /** 方法说明：初始化 JSON DSL 编译器及其默认对象映射器和编译流水线。 */
    public JsonDefinitionCompiler() {
        this(tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build(), CompilerPipeline.defaultPipeline());
    }

    /** 方法说明：初始化 JSON DSL 编译器及其自定义对象映射器。 */
    public JsonDefinitionCompiler(ObjectMapper objectMapper) {
        this(objectMapper, CompilerPipeline.defaultPipeline());
    }

    /** 方法说明：初始化 JSON DSL 编译器、对象映射器和编译流水线。 */
    public JsonDefinitionCompiler(ObjectMapper objectMapper, CompilerPipeline compilerPipeline) {
        this.objectMapper = objectMapper;
        this.compilerPipeline = compilerPipeline;
    }

    /** 方法说明：解析 JSON DSL，校验节点和连线，并编译为不可变执行图。 */
    public ExecutionGraph compile(String json) {
        return compileArtifacts(json).graph();
    }

    /** 方法说明：解析 JSON DSL，并通过多阶段 Compiler Pipeline 输出完整不可变执行制品。 */
    public CompiledDefinition compileArtifacts(String json) {
        DefinitionDocument document = parse(json);
        CompiledDefinition compiled = compilerPipeline.compile(toAst(document));
        log.debug("JSON 流程定义编译成功 processDefId={} version={} nodeCount={} startNode={}",
                document.processDefId, document.version, compiled.graph().nodes().size(), compiled.startNodeKey());
        return compiled;
    }

    /** 方法说明：将 JSON 字符串解析为编译器内部的流程定义文档。 */
    private DefinitionDocument parse(String json) {
        try {
            return objectMapper.readValue(json, DefinitionDocument.class);
        } catch (JacksonException error) {
            log.warn("JSON 流程定义解析失败", error);
            throw new DefinitionCompileException("invalid definition json", error);
        }
    }

    /** 方法说明：将解析后的 JSON 文档转换为结构化 AST，后续交给 Compiler Pipeline。 */
    private DefinitionAst toAst(DefinitionDocument document) {
        return new DefinitionAst(
                document.processDefId,
                document.version,
                document.startNodeKey,
                (document.nodes == null ? List.<NodeDocument>of() : document.nodes).stream()
                        .map(this::toNodeAst)
                        .toList(),
                Boolean.TRUE.equals(document.allowImplicitPassEnd),
                parseTransitionMode(document),
                Boolean.TRUE.equals(document.allowRecallAfterComplete),
                parseVariableMode(document),
                document.declaredVariables == null ? java.util.Set.of() : java.util.Set.copyOf(document.declaredVariables),
                document.variableDefaults == null ? Map.of() : document.variableDefaults,
                parseProcessFormBinding(document));
    }

    /** 方法说明：解析流程级表单绑定（startFormKey / startFormVersion / titleTemplate / approvalLayout）。 */
    private ProcessFormBinding parseProcessFormBinding(DefinitionDocument document) {
        if (document.form == null) {
            return new ProcessFormBinding(document.startFormKey, document.startFormVersion,
                    document.titleTemplate, document.approvalLayout);
        }
        return new ProcessFormBinding(
                document.form.startFormKey != null ? document.form.startFormKey : document.startFormKey,
                document.form.startFormVersion != null ? document.form.startFormVersion : document.startFormVersion,
                document.form.titleTemplate != null ? document.form.titleTemplate : document.titleTemplate,
                document.form.approvalLayout != null ? document.form.approvalLayout : document.approvalLayout);
    }

    /** 方法说明：解析定义级变量保存策略（LENIENT 默认 / USED_ONLY），非法值拒绝编译。 */
    private VariableMode parseVariableMode(DefinitionDocument document) {
        if (document.variableMode == null || document.variableMode.isBlank()) {
            return VariableMode.LENIENT;
        }
        try {
            return VariableMode.valueOf(document.variableMode.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new DefinitionCompileException(
                    "unknown variableMode: " + document.variableMode + "（仅支持 LENIENT/USED_ONLY）");
        }
    }

    /** 方法说明：解析定义级流转模式，非法值直接拒绝编译；缺省为同步（向后兼容）。 */
    private TransitionMode parseTransitionMode(DefinitionDocument document) {
        if (document.transitionMode == null || document.transitionMode.isBlank()) {
            return TransitionMode.SYNC;
        }
        try {
            return TransitionMode.valueOf(
                    document.transitionMode.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new DefinitionCompileException(
                    "unknown transitionMode: " + document.transitionMode + "（仅支持 SYNC/ASYNC）");
        }
    }

    /** 方法说明：将单个 JSON 节点文档转换为 AST 节点，按类型解析不同字段。 */
    private DefinitionAst.NodeAst toNodeAst(NodeDocument node) {
        NodeType nodeType = resolveNodeType(node);
        // 审批策略与通用可选字段缺省值：百分比阈值默认 1.0、链深 8、循环上限 0
        SignStrategyType signStrategy = nodeType == NodeType.APPROVAL ? strategy(node.strategy) : null;
        double percentage = node.percentageThreshold == null ? 1.0 : node.percentageThreshold;
        int chainDepth = node.defaultChainDepth == null ? 8 : node.defaultChainDepth;
        int loopGuard = node.loopGuard == null ? 0 : node.loopGuard;
        List<DefinitionAst.EdgeAst> edges = compileEdges(node);
        String subProcessStart = nodeType == NodeType.SUBPROCESS ? node.subProcessStartNodeKey : null;
        List<String> multiInstanceTargets = nodeType == NodeType.MULTI_INSTANCE && node.multiInstanceTargets != null
                ? List.copyOf(node.multiInstanceTargets) : List.of();

        // 按节点类型解析专有配置，非审批节点忽略审批人/退回/指派等字段
        List<Long> assigneeIds = nodeType == NodeType.APPROVAL && node.assignees != null
                ? List.copyOf(node.assignees) : List.of();
        TimeoutPolicy timeoutPolicy = compileTimeoutPolicy(node);
        SubProcessNodeConfig subProcessConfig =
                nodeType == NodeType.SUBPROCESS ? compileSubProcessConfig(node) : null;
        ForkGroupInfo.JoinMode joinMode =
                nodeType == NodeType.JOIN_GATEWAY ? parseJoinMode(node) : null;
        // 定义级路由策略名（可选）：节点自定义流向逻辑；缺省按 nodeType 回退内置默认策略。
        String routeStrategy = node.routeStrategy == null || node.routeStrategy.isBlank()
                ? null : node.routeStrategy.trim();
        RecallStrategy recallStrategy = nodeType == NodeType.APPROVAL
                ? parseRecallStrategy(node)
                : RecallStrategy.SELF_ONLY;
        ReturnPolicyConfig returnPolicy = nodeType == NodeType.APPROVAL
                ? parseReturnPolicy(node)
                : ReturnPolicyConfig.defaultPolicy();
        DesignationTriggerMode designationTriggerMode = nodeType == NodeType.APPROVAL
                ? parseDesignationTriggerMode(node)
                : DesignationTriggerMode.LAST_APPROVER_ONLY;
        List<DesignationRuleConfig> designations = nodeType == NodeType.APPROVAL
                ? parseDesignations(node)
                : List.of();
        AutomaticNodeConfig automaticConfig = (nodeType == NodeType.SCRIPT
                || nodeType == NodeType.SERVICE_TASK
                || nodeType == NodeType.TIMER)
                ? parseAutomaticConfig(node)
                : AutomaticNodeConfig.empty();
        NodeFormConfig formConfig = nodeType == NodeType.APPROVAL
                ? parseNodeFormConfig(node)
                : NodeFormConfig.empty();

        log.debug("解析节点 key={} type={} strategy={} edges={} assignees={}",
                node.key, nodeType, signStrategy, edges.size(), assigneeIds.size());

        return new DefinitionAst.NodeAst(
                node.key,
                nodeType,
                signStrategy,
                percentage,
                chainDepth,
                edges,
                subProcessStart,
                multiInstanceTargets,
                assigneeIds,
                loopGuard,
                timeoutPolicy,
                subProcessConfig,
                joinMode,
                routeStrategy,
                recallStrategy,
                returnPolicy,
                designationTriggerMode,
                designations,
                automaticConfig,
                formConfig);
    }

    /** 方法说明：解析审批节点级表单权限配置（默认访问级别、字段覆盖矩阵与驳回必填开关）。 */
    private NodeFormConfig parseNodeFormConfig(NodeDocument node) {
        if (node.form == null) {
            return NodeFormConfig.empty();
        }
        NodeFormDocument doc = node.form;
        FieldAccess defaultAccess = parseFieldAccess(doc.defaultAccess, FieldAccess.READONLY, node.key);
        Map<String, NodeFormConfig.FieldPermissionRule> perms = new java.util.LinkedHashMap<>();
        if (doc.fieldPermissions != null) {
            for (var entry : doc.fieldPermissions.entrySet()) {
                if (entry.getKey() == null || entry.getKey().isBlank() || entry.getValue() == null) {
                    continue;
                }
                FieldAccess access = entry.getValue().access == null || entry.getValue().access.isBlank()
                        ? defaultAccess
                        : parseFieldAccess(entry.getValue().access, defaultAccess, node.key);
                perms.put(entry.getKey().trim(), new NodeFormConfig.FieldPermissionRule(access, entry.getValue().required));
            }
        }
        return new NodeFormConfig(doc.formKey, doc.formVersion, defaultAccess, perms,
                Boolean.TRUE.equals(doc.validateOnReject));
    }

    private FieldAccess parseFieldAccess(String raw, FieldAccess fallback, String nodeKey) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            return FieldAccess.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new DefinitionCompileException("unknown field access: " + raw + " at node: " + nodeKey, e);
        }
    }

    /** 方法说明：解析自动节点（SCRIPT / SERVICE_TASK / TIMER）的 Java SPI / Bean / Class 扩展配置。 */
    private AutomaticNodeConfig parseAutomaticConfig(NodeDocument node) {
        if (node.automatic == null) {
            return AutomaticNodeConfig.empty();
        }
        AutomaticNodeDocument doc = node.automatic;
        AutomaticHandlerMode mode = AutomaticHandlerMode.AUTO;
        if (doc.mode != null && !doc.mode.isBlank()) {
            try {
                mode = AutomaticHandlerMode.valueOf(doc.mode.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException error) {
                throw new DefinitionCompileException(
                        "unknown automatic.mode: " + doc.mode + " at node: " + node.key, error);
            }
        }
        return new AutomaticNodeConfig(mode, doc.handler, doc.params, doc.reads, doc.writes);
    }

    /** 方法说明：解析审批节点退回策略配置（流向模式、固定目标/白名单、审批人来源）；未配置时返回默认顺序执行策略。 */
    private ReturnPolicyConfig parseReturnPolicy(NodeDocument node) {
        if (node.returnPolicy == null) {
            return ReturnPolicyConfig.defaultPolicy();
        }
        ReturnPolicyDocument doc = node.returnPolicy;
        // 退回流向模式缺省 SEQUENTIAL（顺序执行），未知枚举值直接拒绝编译
        ReturnMode mode = ReturnMode.SEQUENTIAL;
        if (doc.mode != null && !doc.mode.isBlank()) {
            try {
                mode = ReturnMode.valueOf(doc.mode.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException error) {
                throw new DefinitionCompileException(
                        "unknown returnPolicy.mode: " + doc.mode + " at node: " + node.key, error);
            }
        }
        ReturnAssigneeMode assigneeMode = ReturnAssigneeMode.CONFIGURED_ASSIGNEES;
        if (doc.assigneeMode != null && !doc.assigneeMode.isBlank()) {
            try {
                assigneeMode = ReturnAssigneeMode.valueOf(doc.assigneeMode.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException error) {
                throw new DefinitionCompileException(
                        "unknown returnPolicy.assigneeMode: " + doc.assigneeMode + " at node: " + node.key, error);
            }
        }
        return new ReturnPolicyConfig(mode, doc.fixedTargetNodeKey, doc.allowedTargetNodeKeys, assigneeMode);
    }

    /** 方法说明：解析多人审批节点的指派触发时机，缺省为 LAST_APPROVER_ONLY。 */
    private DesignationTriggerMode parseDesignationTriggerMode(NodeDocument node) {
        if (node.designationTriggerMode == null || node.designationTriggerMode.isBlank()) {
            return DesignationTriggerMode.LAST_APPROVER_ONLY;
        }
        try {
            return DesignationTriggerMode.valueOf(node.designationTriggerMode.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new DefinitionCompileException(
                    "unknown designationTriggerMode: " + node.designationTriggerMode + " at node: " + node.key, error);
        }
    }

    /** 方法说明：解析审批节点的动态指派规则列表。 */
    private List<DesignationRuleConfig> parseDesignations(NodeDocument node) {
        if (node.designations == null || node.designations.isEmpty()) {
            return List.of();
        }
        List<DesignationRuleConfig> rules = new java.util.ArrayList<>(node.designations.size());
        // 逐条解析指派规则，目标节点必填且类型缺省为 ASSIGNEE
        for (DesignationRuleDocument doc : node.designations) {
            if (doc == null || doc.targetNodeKey == null || doc.targetNodeKey.isBlank()) {
                throw new DefinitionCompileException(
                        "designation rule targetNodeKey is required at node: " + node.key);
            }
            DesignationType type = DesignationType.ASSIGNEE;
            if (doc.type != null && !doc.type.isBlank()) {
                try {
                    type = DesignationType.valueOf(doc.type.trim().toUpperCase(Locale.ROOT));
                } catch (IllegalArgumentException error) {
                    throw new DefinitionCompileException(
                            "unknown designation type: " + doc.type + " at node: " + node.key, error);
                }
            }
            rules.add(new DesignationRuleConfig(
                    doc.targetNodeKey,
                    type,
                    Boolean.TRUE.equals(doc.required),
                    Boolean.TRUE.equals(doc.multiple),
                    doc.candidateAssigneeIds,
                    Boolean.TRUE.equals(doc.useTargetNodeAssignees)));
        }
        return List.copyOf(rules);
    }

    /** 方法说明：解析审批节点跨节点撤回策略，缺省为 SELF_ONLY；未知枚举值拒绝编译。 */
    private RecallStrategy parseRecallStrategy(NodeDocument node) {
        if (node.recallStrategy == null || node.recallStrategy.isBlank()) {
            return RecallStrategy.SELF_ONLY;
        }
        try {
            return RecallStrategy.valueOf(node.recallStrategy.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new DefinitionCompileException(
                    "unknown recallStrategy: " + node.recallStrategy + " at node: " + node.key, error);
        }
    }

    /** 方法说明：解析 JOIN 节点汇聚模式（wait_all / drop_terminated），缺省 WAIT_ALL。 */
    private ForkGroupInfo.JoinMode parseJoinMode(NodeDocument node) {
        if (node.joinMode == null || node.joinMode.isBlank()) {
            return ForkGroupInfo.JoinMode.WAIT_ALL;
        }
        try {
            return ForkGroupInfo.JoinMode.valueOf(
                    node.joinMode.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new DefinitionCompileException("unknown joinMode: " + node.joinMode + " at node: " + node.key);
        }
    }

    /** 方法说明：解析 SUBPROCESS 节点独立实例模式配置；未配置任何实例模式字段时返回空配置。 */
    private SubProcessNodeConfig compileSubProcessConfig(NodeDocument node) {
        boolean hasInstanceFields = (node.subProcessKeys != null && !node.subProcessKeys.isEmpty())
                || (node.subProcessResolver != null && !node.subProcessResolver.isBlank())
                || node.completionCondition != null || node.requiredCount != null
                || (node.writebackVariables != null && !node.writebackVariables.isEmpty())
                || node.onErrorPolicy != null
                || node.cancelRemainingOnComplete != null;
        if (!hasInstanceFields) {
            return null;
        }
        // 独立实例模式与内联片段模式互斥，不能同时指定子流程起始节点
        if (node.subProcessStartNodeKey != null && !node.subProcessStartNodeKey.isBlank()) {
            throw new DefinitionCompileException(
                    "SUBPROCESS node cannot configure both subProcessStartNodeKey and instance mode: " + node.key);
        }
        // 完成条件、异常策略与取消剩余开关均按缺省值补齐，M_OF_N 要求 requiredCount >= 1
        SubProcessCompletionCondition completion =
                node.completionCondition == null || node.completionCondition.isBlank()
                        ? SubProcessCompletionCondition.ALL
                        : parseCompletionCondition(node.key, node.completionCondition);
        SubProcessErrorPolicy onError =
                node.onErrorPolicy == null || node.onErrorPolicy.isBlank()
                        ? SubProcessErrorPolicy.WAIT
                        : parseErrorPolicy(node.key, node.onErrorPolicy);
        int requiredCount = node.requiredCount == null ? 1 : node.requiredCount;
        if (completion == SubProcessCompletionCondition.M_OF_N && requiredCount < 1) {
            throw new DefinitionCompileException(
                    "requiredCount must be >= 1 for M_OF_N completion: " + node.key);
        }
        boolean cancelRemaining = node.cancelRemainingOnComplete == null || node.cancelRemainingOnComplete;
        boolean waitForCompletion = node.waitForCompletion == null || node.waitForCompletion;
        return new SubProcessNodeConfig(
                node.subProcessKeys == null ? List.of() : node.subProcessKeys,
                node.subProcessResolver,
                completion,
                requiredCount,
                node.writebackVariables == null ? List.of() : node.writebackVariables,
                onError,
                cancelRemaining,
                waitForCompletion);
    }

    /** 方法说明：解析完成条件枚举，非法值直接拒绝编译。 */
    private SubProcessCompletionCondition parseCompletionCondition(
            String nodeKey, String raw) {
        try {
            return SubProcessCompletionCondition.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new DefinitionCompileException(
                    "unknown completionCondition: " + raw + " at node: " + nodeKey);
        }
    }

    /** 方法说明：解析异常终止策略枚举，非法值直接拒绝编译。 */
    private SubProcessErrorPolicy parseErrorPolicy(String nodeKey, String raw) {
        try {
            return SubProcessErrorPolicy.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new DefinitionCompileException(
                    "unknown onErrorPolicy: " + raw + " at node: " + nodeKey);
        }
    }

    /** 方法说明：解析节点 timeout 配置；未配置时返回禁用策略。 */
    private TimeoutPolicy compileTimeoutPolicy(NodeDocument node) {
        if (node.timeout == null) {
            return TimeoutPolicy.disabled();
        }
        if (node.type != null && !"APPROVAL".equals(node.type)) {
            throw new DefinitionCompileException("timeout is supported only on APPROVAL nodes: " + node.key);
        }
        if (node.timeout.afterSeconds == null || node.timeout.afterSeconds <= 0) {
            throw new DefinitionCompileException("timeout.afterSeconds must be greater than zero: " + node.key);
        }
        if (node.timeout.action == null || node.timeout.action.isBlank()) {
            throw new DefinitionCompileException("timeout.action is required: " + node.key);
        }
        try {
            return new TimeoutPolicy(node.timeout.afterSeconds,
                    TimeoutAction.valueOf(node.timeout.action),
                    Boolean.TRUE.equals(node.timeout.notify));
        } catch (IllegalArgumentException error) {
            throw new DefinitionCompileException("unknown timeout action: " + node.timeout.action, error);
        }
    }

    /** 方法说明：从 JSON 的 type 字段解析节点类型，未指定 type 时按 strategy 推断。 */
    private NodeType resolveNodeType(NodeDocument node) {
        if (node.type != null && !node.type.isBlank()) {
            try {
                return NodeType.valueOf(node.type);
            } catch (IllegalArgumentException error) {
                throw new DefinitionCompileException("unknown node type: " + node.type, error);
            }
        }
        if (node.strategy != null) {
            if ("GATEWAY".equals(node.strategy)) {
                return NodeType.EXCLUSIVE_GATEWAY;
            }
            return NodeType.APPROVAL;
        }
        throw new DefinitionCompileException("node type or strategy is required: " + node.key);
    }

    /** 方法说明：将 JSON edges 数组编译为 EdgeAst 列表，保存原始条件表达式与触发词。 */
    private List<DefinitionAst.EdgeAst> compileEdges(NodeDocument node) {
        if (node.edges == null || node.edges.isEmpty()) {
            return List.of();
        }
        return node.edges.stream()
                .map(e -> {
                    EdgeTrigger trigger = e.trigger == null || e.trigger.isBlank()
                            ? null
                            : parseEdgeTrigger(node.key, e.trigger);
                    return new DefinitionAst.EdgeAst(e.target, trigger, e.condition);
                })
                .toList();
    }

    /** 方法说明：解析连线触发词，非法值直接拒绝编译。 */
    private EdgeTrigger parseEdgeTrigger(String nodeKey, String raw) {
        try {
            return EdgeTrigger.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new DefinitionCompileException(
                    "unknown edge trigger: " + raw + " at node: " + nodeKey);
        }
    }

    /** 方法说明：解析节点策略名称，并转换为受支持的签核策略枚举。 */
    private SignStrategyType strategy(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new DefinitionCompileException("node strategy is required for APPROVAL nodes");
        }
        try {
            return SignStrategyType.valueOf(raw);
        } catch (IllegalArgumentException error) {
            throw new DefinitionCompileException("unknown sign strategy: " + raw, error);
        }
    }

    /** JSON 流程定义文档。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    static class DefinitionDocument {
        public Long processDefId;
        public int version;
        public String startNodeKey;
        /** 是否允许 PASS（正常完成）无出线时隐式补 END，默认 false（编译期报错）。 */
        public Boolean allowImplicitPassEnd;
        /** 定义级流转模式：SYNC（默认）/ASYNC。ASYNC 时请求只提交节点决策，下游自动链异步续跑。 */
        public String transitionMode;
        /** 是否允许流程实例结束后（到达 End）仍从末尾节点撤回复活，默认 false。 */
        public Boolean allowRecallAfterComplete;
        /** 变量保留策略：LENIENT（默认）/ USED_ONLY。 */
        public String variableMode;
        /** 显式声明需保留的变量路径集合。 */
        public List<String> declaredVariables;
        /** 流程级变量默认值（供版本升级回填使用）。 */
        public Map<String, Object> variableDefaults;
        /** 顶层表单绑定快捷字段（与 form 对象二选一）。 */
        public String startFormKey;
        public Integer startFormVersion;
        public String titleTemplate;
        public String approvalLayout;
        /** 流程级表单绑定对象。 */
        public ProcessFormDocument form;
        public List<NodeDocument> nodes;
    }

    /** JSON 节点文档，支持多节点类型字段。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    static class NodeDocument {
        /** 节点展示名称（设计器可编辑，仅用于展示，不参与流转逻辑）。 */
        public String name;
        /** 节点唯一标识。 */
        public String key;
        /** 节点类型（START/END/APPROVAL/EXCLUSIVE_GATEWAY/INCLUSIVE_GATEWAY/PARALLEL_GATEWAY/JOIN_GATEWAY/SUBPROCESS/MULTI_INSTANCE/SERVICE_TASK/SCRIPT/TIMER）。 */
        public String type;
        /** 审批签核策略（仅 APPROVAL 节点需要：COUNTERSIGN/OR_SIGN/PERCENTAGE）。 */
        public String strategy;
        /** 比例签核阈值（仅 PERCENTAGE 策略需要）。 */
        public Double percentageThreshold;
        /** 自动流转深度限制。 */
        public Integer defaultChainDepth;
        /** 自动循环允许的最大回合数，0 表示未显式声明（仅自环节点需配置，普通节点不加限次）。 */
        public Integer loopGuard = 0;
        /** JOIN 节点汇聚模式（wait_all=等满全部默认 / drop_terminated=分支终态剔除后放行）。 */
        public String joinMode;
        /** 定义级路由策略名（可选）：自定义流向逻辑；缺省按节点类型回退内置默认策略。 */
        public String routeStrategy;
        /** 审批节点跨节点撤回策略：SELF_ONLY（默认，仅撤回本人）/ ALL_NODE_TASKS（撤回整节点全部任务）。 */
        public String recallStrategy;
        /** 审批节点退回策略（可选）。 */
        public ReturnPolicyDocument returnPolicy;
        /** 多人审批节点的动态指派触发时机：LAST_APPROVER_ONLY（默认）/ EVERY_APPROVER。 */
        public String designationTriggerMode;
        /** 审批节点后续动态指派规则列表（可同时指派后续审批节点审批人或网关分支）。 */
        public List<DesignationRuleDocument> designations;
        /** 连线列表（每条含 target、可选 trigger=REJECT、可选 condition 表达式）。 */
        public List<EdgeDocument> edges;
        /** 审批处理人 ID 列表（仅 APPROVAL 节点使用，节点激活时按列表创建任务）。 */
        public List<Long> assignees;
        /** 节点超时策略（仅 APPROVAL 节点使用）。 */
        public TimeoutDocument timeout;
        /** 子流程起始节点 key（仅 SUBPROCESS 节点使用，内联片段模式）。 */
        public String subProcessStartNodeKey;
        /** 子流程静态流程 key 列表（仅 SUBPROCESS 节点使用，独立实例模式）。 */
        public List<String> subProcessKeys;
        /** 动态子流程解析器 bean 名（仅 SUBPROCESS 节点使用，独立实例模式）。 */
        public String subProcessResolver;
        /** 子流程完成条件：ALL/ANY/M_OF_N（仅 SUBPROCESS 节点使用，默认 ALL）。 */
        public String completionCondition;
        /** M-of-N 完成个数（仅 SUBPROCESS 节点 M_OF_N 条件使用，默认 1）。 */
        public Integer requiredCount;
        /** 达标放行后是否自动取消剩余未完成子流程（默认 true，仅 ANY / M_OF_N 场景生效）。 */
        public Boolean cancelRemainingOnComplete;
        /** 是否等待子流程完成（默认 true 阻塞主流程；false 为异步触发不阻塞主流程）。 */
        public Boolean waitForCompletion;
        /** 子流程完成后回写父流程的变量名列表（仅 SUBPROCESS 节点使用）。 */
        public List<String> writebackVariables;
        /** 子流程异常终止策略：WAIT/CONTINUE/TERMINATE_PARENT（默认 WAIT）。 */
        public String onErrorPolicy;
        /** 多实例目标节点 key 列表（仅 MULTI_INSTANCE 节点需要）。 */
        public List<String> multiInstanceTargets;
        /** 自动节点（SCRIPT / SERVICE_TASK / TIMER）的 Java Bean / SPI / 自定义 Class 扩展配置。 */
        public AutomaticNodeDocument automatic;
        /** 审批节点级表单权限配置。 */
        public NodeFormDocument form;
    }

    /** JSON 流程级表单绑定文档。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    static class ProcessFormDocument {
        public String startFormKey;
        public Integer startFormVersion;
        public String titleTemplate;
        public String approvalLayout;
    }

    /** JSON 审批节点表单权限配置文档。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    static class NodeFormDocument {
        public String formKey;
        public Integer formVersion;
        public String defaultAccess;
        public Map<String, FieldPermissionDocument> fieldPermissions;
        public Boolean validateOnReject;
    }

    /** JSON 单字段权限覆盖文档。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    static class FieldPermissionDocument {
        public String access;
        public Boolean required;
    }

    /** JSON 自动节点 Java 处理器配置。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    static class AutomaticNodeDocument {
        /** 绑定模式：AUTO（默认）/ BEAN / SPI / CLASS。 */
        public String mode;
        /** 处理器标识：Spring Bean 名、SPI 名称或自定义 Java 全限定类名。 */
        public String handler;
        /** 节点静态参数（以只读 Map 透传至 JavaTaskContext.params）。 */
        public Map<String, Object> params;
        /** 处理器显式声明会读取的变量路径（USED_ONLY 模式合并入白名单）。 */
        public List<String> reads;
        /** 处理器显式声明会写入的变量名（USED_ONLY 模式合并入白名单并做命名冲突检测）。 */
        public List<String> writes;
    }

    /** JSON 连线文档。 */
    static class EdgeDocument {
        /** 目标节点 key。 */
        public String target;
        /** 触发词（仅 REJECT），缺省为无条件线（正常完成即走）。 */
        public String trigger;
        /** 条件表达式字符串（如 "amount > 10000"），编译期解析为 ExpressionIR。 */
        public String condition;
    }

    /** JSON 节点超时配置。 */
    static class TimeoutDocument {
        /** 从任务创建起计算的超时秒数。 */
        public Long afterSeconds;
        /** 超时动作：AUTO_APPROVE/AUTO_REJECT/NOTIFY。 */
        public String action;
        /** 是否额外产生超时通知事件。 */
        public Boolean notify;
    }

    /** JSON 节点退回策略配置。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    static class ReturnPolicyDocument {
        /** 退回流向模式：SEQUENTIAL / DIRECT_RETURN / USER_SELECT。 */
        public String mode;
        /** 固定退回目标节点 key（为空时由用户在历史节点+开始节点中选择）。 */
        public String fixedTargetNodeKey;
        /** 手动选择模式下的可选白名单（为空表示不额外限制）。 */
        public List<String> allowedTargetNodeKeys;
        /** 退回目标节点审批人策略：CONFIGURED_ASSIGNEES / HISTORICAL_APPROVERS。 */
        public String assigneeMode;
    }

    /** JSON 动态指派规则配置。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    static class DesignationRuleDocument {
        /** 被指派的目标节点 key（审批节点或排他/包容网关节点）。 */
        public String targetNodeKey;
        /** 指派类型：ASSIGNEE / GATEWAY_BRANCH。 */
        public String type;
        /** 是否必填。 */
        public Boolean required;
        /** 是否允许多选（排他网关强制为 false）。 */
        public Boolean multiple;
        /** 候选审批人 ID 白名单（仅 ASSIGNEE 类型适用）。 */
        public List<Long> candidateAssigneeIds;
        /** 审批人指派候选池是否追加目标审批节点的静态审批人。 */
        public Boolean useTargetNodeAssignees;
    }
}
