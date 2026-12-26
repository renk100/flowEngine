/**
 * 模块说明：实现 Workflow Kernel 的默认内存调度中枢。
 */
package com.workflow.runtime.kernel;

import com.workflow.changeset.ActivationIntent;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.ForkGroupChange;
import com.workflow.changeset.ForkGroupRemoval;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.changeset.JoinArrivalChange;
import com.workflow.changeset.JoinArrivalRemoval;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.TransitionMode;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.JoinDependency;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.ForkResult;
import com.workflow.runtime.token.ExecutionTokenManager;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.ForkGroupInfo;
import com.workflow.runtime.model.TokenState;
import com.workflow.runtime.model.ScopeType;
import com.workflow.runtime.node.KernelSignal;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.NodeExecutionResult;
import com.workflow.runtime.node.NodeExecutor;
import com.workflow.runtime.node.NodeExecutorResolver;
import com.workflow.runtime.node.RouteTableReader;
import com.workflow.runtime.node.RuntimeExecutionOverrides;
import com.workflow.runtime.state.NodeState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.stream.Stream;
import com.workflow.common.NodeIdCodec;
import com.workflow.common.VariableCodec;
import com.workflow.common.enums.NodeType;


/**
 * 默认 Workflow Kernel 调度中枢。
 *
 * 概念说明：Kernel 是流程引擎的"调度中枢"——一个命令进来后它负责：
 * 选节点执行器（resolveExecutor）→ 发信封给节点执行（dispatch）→ 解释信号推进 Token
 * （applySignals，用 ExecutionTokenManager 动 Token 树）→ 必要时自动流转下一节点（schedule 循环）。
 * 对比：NodeExecutor 是"节点内部怎么干"，Kernel 是"下一步干什么"。
 *
 * 为什么有这个类（设计动机）：
 * - 流程推进不是"每命令一步"：审批通过后往往要一连串自动走到下一个"人等"节点
 *   （审批→网关→审批……）。Kernel 负责把这条自动链一次跑完，避免每个自动节点都要
 *   单独发一个命令（那会产生大量 WAL 往返，且中间节点状态无法原子落库）。
 * - NodeExecutor 保持"纯净"（不碰 Token 树、不碰数据库），所有 Token 推进逻辑收敛在
 *   Kernel，这样节点类型扩展时不用重复实现 Move/Fork/Join 语义。
 *
 * 依赖说明：
 * - nodeExecutor 是默认的单一节点执行器（向后兼容）。
 * - nodeExecutorResolver 可选，提供按节点 key 路由到不同 NodeExecutor 的能力。
 * - compiledDefinition 可选，提供 JumpTable 和 JoinDependency 查表能力。
 * - executionTokenManager 负责 Token 的 Fork / Merge / Move 生命周期管理。
 * - joinArrivals 是内存中的 Join 半汇聚集合（按 instanceId:joinNodeKey 隔离，防跨实例污染）。
 *
 * 线程模型说明：Kernel 本身无锁、无共享可变状态（半汇聚集合为并发容器），
 * 由 SerialShardExecutor 保证同一实例的命令串行进入——Kernel 只需在"实例内"语义上正确。
 */
public class DefaultWorkflowKernel implements WorkflowKernel {
    private static final Logger log = LoggerFactory.getLogger(DefaultWorkflowKernel.class);

    /**
     * 自动流转链的最大深度（16 跳）。
     * 为什么需要上限：一条审批链理论可无限长（自环/坏定义/网关互踢），
     * 没有上限会让单个 Worker 无限自旋、拖垮其他实例的命令；16 跳覆盖正常业务
     * （并行网关一条链通常 <10 跳），超限只是"分批"而不是失败——剩余由下一命令继续。
     */
    private static final int MAX_CHAIN_DEPTH = 16;

    /** 默认节点执行器（回退目标）：解析器未命中、或未配置解析器时兜底用审批运行时。 */
    private final NodeExecutor nodeExecutor;
    /** 可选：按节点 key 路由到定义级运行时（网关跳转表、子流程、开始/结束等）。 */
    private final NodeExecutorResolver nodeExecutorResolver;
    /** Token 树操作器：Fork/Merge/Move/Spawn 的不可变快照派生。 */
    private final ExecutionTokenManager executionTokenManager;
    /** 可选：编译制品（Join 依赖表、节点 loopGuard 等查表）。命令自带制品时优先用命令的。 */
    private final CompiledDefinition compiledDefinition;
    /**
     * Join 半汇聚集合：joinKey(instanceId:joinNodeKey) → 已到达的 Token ID 集合。
     * 为什么用 Map<Set> 而不是单例集合：不同实例、不同 Join 节点的汇聚互相独立，
     * 必须按 key 隔离，否则两个实例的分支会互相"凑数"导致错误的汇聚。
     * 为什么用 ConcurrentHashMap：恢复编排（seedJoinArrival）可能在非 Worker 线程调用。
     */
    private final Map<String, Set<Long>> joinArrivals = new ConcurrentHashMap<>();
    /**
     * 已完成的 Join 汇聚（按 instanceId:joinNodeKey）。
     * 为什么需要：回签/跳转把流程拉回 Join 之前的节点重走时，会再次产生"到达"信号；
     * 若重建半汇聚集合，这些多余 Token 永远凑不齐阈值而挂死。标记"已汇聚过"后
     * 后续到达直接穿过（见 applySignals 的 JOIN 分支）。
     */
    private final Set<String> completedJoins = ConcurrentHashMap.newKeySet();
    /**
     * 网关 fork 组集中登记：fork 父 Token ID → 汇聚信息。
     * 为什么集中一处：一次网关 fork 派生的所有分支共享同一 ForkGroupInfo（expectedCount 动态确定），
     * 分散在每个子 Token 上会有冗余与一致性问题——join 到达时从分支的父 Token ID 反查这一份记录。
     * 为什么 key 用父 Token ID：fork 出的每个子 Token 的 parentTokenId 都指向 fork 父 Token，
     * 无需改动子 Token 结构即可稳定反查；普通节点扇出（start/审批 PASS 多线）不登记，join 直接穿过。
     *
     * <p>持久化：fork/剔除产生的配额写入 ChangeSet（fork_group_state 表），Join 收敛后立即删除；
     * 启动时 RecoveryOrchestrator 调 {@link #seedForkGroup} 重建。本 Map 只是热路径缓存，
     * 不是事实来源。</p>
     */
    private final Map<Long, ForkGroupInfo> forkGroups = new ConcurrentHashMap<>();
    /**
     * 网关 fork 组元数据：fork 父 Token ID → 外层父 Token ID、网关节点 key、派生分支目标与子 Token ID。
     *
     * <p>用途有二：① 嵌套 Fork-Join 收敛时将合并 Token 重新挂回外层父 Token，并终态化内层锚点 Token；
     * ② 分支经过单分支 Join（如排他/单命中包容汇聚）时校验可达分支数，避免误抢外层 fork 组造成死锁。</p>
     */
    private final Map<Long, ForkMeta> forkMetaByTokenId = new ConcurrentHashMap<>();
    /** 可选：Token 仓库，用于在进程重启或未预热时兜底反查 fork 锚点 Token 的外层父 ID 与所在节点。 */
    private volatile ExecutionTokenRepository executionTokenRepository;
    /** Join 半汇聚最近更新时间：按 key 单独老化（7 天），避免误清长审批流程中的未收敛到达记录。 */
    private final Map<String, Long> joinArrivalUpdatedAt = new ConcurrentHashMap<>();
    /** 半汇聚超时回收阈值（7 天，与 fork_group_state 保留窗口对齐）。 */
    private static final long JOIN_STALE_TIMEOUT_MS = 7L * 24 * 60 * 60 * 1000L;
    /** 惰性巡检扫描间隔（1 小时）：避免每次 JOIN 信号全表遍历。 */
    private static final long JOIN_CLEANUP_INTERVAL_MS = 60L * 60 * 1000L;
    /** 上次半汇聚清理时间戳；初始化为当前时间，防止启动恢复后首次 applyJoin 立即触发扫描。 */
    private volatile long lastJoinCleanupTime = System.currentTimeMillis();
    /**
     * 流转记录 ID 序号。
     * 为什么不用 Snowflake：流转记录是诊断/审计用途，高频产生且不要求跨节点唯一到全局，
     * 用"毫秒时间戳*质数 + 序号"派生确定性 ID：同一批次多条不撞主键、
     * 重启后时间戳变化不与历史撞、WAL 重放同一批次产生同 ID 天然幂等。
     */
    private final AtomicLong transitionSeq = new AtomicLong();

    /** 方法说明：注入单一节点执行器，创建默认 Kernel（向后兼容构造函数）。
     * 为什么保留：大量单元测试与老调用方只关心"单个节点类型"的调度，
     * 用默认 ExecutionTokenManager（8000 起始的自增 ID）即可完成验证。 */
    public DefaultWorkflowKernel(NodeExecutor nodeExecutor) {
        this(nodeExecutor, null, new DefaultExecutionTokenManager(new AtomicLong(8000L)::incrementAndGet), null);
    }

    /** 方法说明：注入节点执行器和 Token 管理器，创建 Kernel。 */
    public DefaultWorkflowKernel(NodeExecutor nodeExecutor, ExecutionTokenManager executionTokenManager) {
        this(nodeExecutor, null, executionTokenManager, null);
    }

    /** 方法说明：注入全部依赖，创建完整 Kernel（支持路由和编译制品查表）。 */
    public DefaultWorkflowKernel(
            NodeExecutor nodeExecutor,
            NodeExecutorResolver nodeExecutorResolver,
            ExecutionTokenManager executionTokenManager,
            CompiledDefinition compiledDefinition) {
        // 为什么做非空校验：Kernel 是运行时核心，两个必选依赖缺失会导致
        // 运行时 NullPointerException 更难定位；fail-fast 在构造期暴露装配错误。
        if (nodeExecutor == null) {
            throw new IllegalArgumentException("nodeExecutor is required");
        }
        if (executionTokenManager == null) {
            throw new IllegalArgumentException("executionTokenManager is required");
        }
        this.nodeExecutor = nodeExecutor;
        this.nodeExecutorResolver = nodeExecutorResolver;
        this.executionTokenManager = executionTokenManager;
        this.compiledDefinition = compiledDefinition;
    }

    /**
     * 方法说明：单步调度——当前节点的完整执行流程：
     * 1. resolveExecutor：按节点 key 选节点执行器（路由不到回退默认）；
     * 2. nodeExecutor.execute：节点只做内部逻辑，返回 ChangeSet + KernelSignal；
     * 3. applySignals：解释信号，用 ExecutionTokenManager 推进 / 派生 / 汇聚 Token；
     * 4. Scope 收口：非 ROOT 作用域走到 END 节点 → Token 置 COMPLETED + 生成 ScopeCompletion。
     *
     * 为什么 dispatch 只处理"当前节点一步"而不是整条链：
     * dispatch 是自动流转循环（scheduleBranch）的单步原语，职责单一——
     * "这个节点这次执行完了 Token 应该停在哪"。链式推进由调用方循环驱动，
     * 这样 loopGuard / chainDepth / 变量叠加等横切逻辑可以在循环层统一处理。
     */
    /** 方法说明：单步调度——当前节点的完整执行流程。
     *  链路总览：<b>选执行器 → 节点干活 → 副作用收敛 → 事件 → 动 Token 树 → 记轨迹 → END 收口</b>。
     *  <ul>
     *   <li>dispatch 是自动流转循环（scheduleBranch）的单步原语，职责单一：
     *       "这个节点这次执行完了 Token 应该停在哪"。链式推进由调用方循环驱动，
     *       这样 loopGuard / chainDepth / 变量叠加等横切逻辑可以在循环层统一处理。</li>
     *   <li>返回的 KernelResult 携带：最终 Token 快照、派生分支(子 Token)、
     *       本轮累计 ChangeSet（业务变更 + Token 快照）、调度信号、父 Token、scope 完成标记。</li>
     *  </ul> */
    @Override
    public KernelResult dispatch(NodeExecutionCommand command) {
        String nodeKey = command.token().currentNodeKey();
        log.debug("Kernel dispatch 开始 nodeKey={} tokenId={}", nodeKey, command.token().tokenId());

        // ① 选执行器：按节点 key 路由到对应 NodeExecutor（按类型共享路由，未命中回退默认审批运行时）；
        //    "节点怎么治理"是 NodeExecutor 的事，Kernel 只负责"如何推进 Token"。
        NodeExecutor nodeExecutor = resolveExecutor(command);

        // ② 节点干活：执行对应节点的运行处理类（审批/网关/起始/终止…）。NodeExecutor 是"纯净"的：
        //    不碰 Token 树、不碰数据库，只依据当前 NodeState + 命令产出 ChangeSet（业务变更）
        //    与 KernelSignal（下一步去哪的意图）。副作用（落库/WAL）由外层提交器统一完成。
        NodeExecutionResult nodeResult = nodeExecutor.execute(command);

        // ③ DROP_TERMINATED 剔除（并行汇聚增强）：网关 fork 出的某分支节点若进入"脱离终态"
        //    （节点状态 REJECTED/JUMPED/VOIDED，而非正常 APPROVED 继续走到 join），说明该分支
        //    不再参与汇聚——从所属 fork 组的需到达数里剔除 1，让 join 能提前放行，避免死等。
        //    仅对明配 DROP_TERMINATED 模式的 join 生效（默认 WAIT_ALL 严格并行，不受影响）。
        //  如果这条并行分支已经“走死”了（驳回/跳转/作废），就告诉 Join：这条分支不会来了，少等一个。
        considerDropTerminated(command, nodeResult);

        // ④ 补事件：把节点级生命周期事件（NODE_STARTED/COMPLETED 等）追加进 ChangeSet，
        //    与业务变更同一批次落库，保证"事件随状态原子提交"（Outbox 语义）。
        appendGenericLifecycleEvents(command, nodeResult);

        // ⑤ 动 Token 树（Kernel 核心一步）：解释节点返回的 KernelSignal，用 ExecutionTokenManager
        //    推进/派生/汇聚 Token——MOVE 移光标、FORK 派生子 Token、JOIN 半汇聚合并、SPAWN_SCOPE
        //    开子作用域、NONE 原地停留。这是 Token 树唯一变更点，配合不可变快照保证无锁安全。
        KernelResult result = applySignals(command, nodeResult);

        // ⑥ 记轨迹：基于"信号解释后"的最终结果记录节点流转（from→to），供审计/诊断。
        //    为什么在信号解释之后而不是节点执行时：节点只返回"意图"，真正去向要等 applySignals
        //    把 Token 推进/替换后才确定，在最终结果上记录才准确。
        recordNodeTransitions(command, nodeResult, result);

        // ⑦ END 节点收口。定义来源优先取命令携带的编译制品：同一进程可能运行多个版本的定义，
        //    必须按 Token 绑定的版本判定（不能用 Kernel 构造时注入的全局制品，否则会串版本）。
        CompiledDefinition commandDefinition = command.compiledDefinition() != null
                ? command.compiledDefinition() : compiledDefinition;
        // 判断当前 Token 是否走到了 END 节点：走到底即完成（COMPLETED）。
        // ROOT 作用域 = 实例终止（terminate-end 语义）：这条分支已经到终点，永远不会再到 Join，
        // 若只完成当前 Token 而让兄弟分支继续等，WAIT_ALL 汇聚会永久等不齐。这里显式把实例
        // 落为 COMPLETED，不再依赖"所有 Token 都完成"的启发式判断——后者取决于 END 是否与
        // fork 同批，结果不稳定（同批时父 Token 快照仍在 ChangeSet，慢路径会返回 false）。
        // 非 ROOT 作用域（内联子流程/多实例）不是实例终止：只生成 ScopeCompletion 通知父作用域。
        if (commandDefinition != null
                && commandDefinition.graph().node(command.token().currentNodeKey())
                .map(node -> node.nodeType() == NodeType.END)
                .orElse(false)) {
            ExecutionToken completed = result.token().withTokenState(TokenState.COMPLETED);
            ScopeCompletion scopeCompletion = null;
            if (completed.scopeType() == ScopeType.ROOT) {
                if (result.changeSet().getInstanceStatusChange() == null) {
                    result.changeSet().setInstanceStatusChange(
                            new InstanceStatusChange("RUNNING", "COMPLETED"));
                }
            } else {
                scopeCompletion = new ScopeCompletion(completed.tokenId(), completed.parentTokenId());
            }
            result = new KernelResult(completed, result.forkedTokens(), result.changeSet(),
                    result.signals(), result.parentToken(), scopeCompletion);
        }

        log.debug("Kernel dispatch 完成 nodeKey={} -> nextNodeKey={} hasFork={}",
                nodeKey, result.token().currentNodeKey(), result.hasFork());
        return result;
    }

    /**
     * 方法说明：记录节点流转轨迹——基于 applySignals 后的最终信号（Join 汇聚完成后已替换为
     * MOVE 下一跳；Fork 为每个并行分支分别生成一条独立流转记录），from==to 的挂起记录
     * （如 Join 半汇聚）跳过。
     *
     * <p>为什么 FORK 按分支拆条而不是逗号拼接：流转图染色、定义级热力轨迹、不可逆自动节点
     * 校验均按单条 (from -> to) 边精确匹配，拆分记录既避免 64 字符列宽截断，也无需下游解析逗号串。</p>
     *
     * 为什么流转记录在"信号解释之后"而不是"节点执行时"生成：
     * 节点返回的信号只是"意图"（如 JOIN 信号最初指向 Join 自身），真正的去向要等
     * applySignals 把 Token 推进/汇聚/替换后才能确定；在最终结果上记录才能保证
     * from→to 与 execution_token 的落库一致，避免"记录说去了 A、Token 实际在 B"。
     */
    private void recordNodeTransitions(NodeExecutionCommand command, NodeExecutionResult nodeResult,
                                       KernelResult result) {
        List<String> nexts = result.signals().stream()
                .filter(KernelSignal::requiresScheduling)
                // Join 半汇聚挂起信号（target 仍是 Join 自己）不记流转，汇聚完成已被替换为 MOVE 才记
                .filter(signal -> signal.type() != KernelSignal.SignalType.JOIN)
                .flatMap(signal -> signal.type() == KernelSignal.SignalType.FORK
                        ? (signal.forkTargetNodeKeys() == null ? Stream.empty() : signal.forkTargetNodeKeys().stream())
                        : Stream.ofNullable(signal.targetNodeKey()))
                .filter(target -> target != null && !target.isBlank())
                .distinct()
                .toList();
        if (nexts.isEmpty()) {
            return;
        }
        LocalDateTime now = LocalDateTime.now();
        Long instanceId = command.nodeState().getInstanceId();
        String fromNodeKey = command.token().currentNodeKey();
        for (String target : nexts) {
            // to_node_def_key 列宽 64：单个节点 key 超长时防御性截断
            String safeTarget = target.length() > 64 ? target.substring(0, 61) + "..." : target;
            // recordId 用毫秒时间戳 + 序号派生：同一调度批次多条记录不撞主键，重启后不撞历史
            nodeResult.changeSet().addTransitionLogChange(new TransitionLogChange(
                    Math.abs(System.currentTimeMillis() * 1_000_003L
                            + (transitionSeq.incrementAndGet() & 0xFFFFF)),
                    instanceId,
                    fromNodeKey,
                    safeTarget,
                    "NODE_TRANSITION",
                    now));
        }
    }

    /**
     * 方法说明：为非审批节点补齐统一生命周期事件；审批节点已在自身激活语义中批量生成事件。
     *
     * 为什么需要这个补齐逻辑：审批节点激活时（ApprovalNodeExecutor）会一次生成
     * NODE_STARTED/TASKS_CREATED/NODE_COMPLETED/NODE_LEFT，但自动节点（网关/开始/结束/
     * 子流程等）没有任务语义，不会自带事件。为了让事件 Outbox 的消费方（监控/通知/追踪）
     * 能对"所有节点"拿到统一的节点生命周期事件，这里按信号与状态变化补发缺失的事件。
     * 为什么都要"判重"：节点执行器可能已生成同类型事件，直接追加会重复（幂等性要求）。
     */
    private void appendGenericLifecycleEvents(NodeExecutionCommand command, NodeExecutionResult nodeResult) {
        ChangeSet changeSet = nodeResult.changeSet();
        Long instanceId = command.nodeState().getInstanceId();
        Long nodeId = command.nodeState().getNodeId();
        // ① 单遍扫描事件流，登记节点执行器已产生的事件类型（三类判重 O(1)，全齐即提前返回——零追加开销）
        boolean hasStarted = false;
        boolean hasCompleted = false;
        boolean hasLeft = false;
        for (EventChange event : changeSet.getEventChanges()) {
            switch (event.eventType()) {
                case "NODE_STARTED" -> hasStarted = true;
                case "NODE_COMPLETED" -> hasCompleted = true;
                case "NODE_LEFT" -> hasLeft = true;
                default -> { }
            }
            if (hasStarted && hasCompleted && hasLeft) {
                return;
            }
        }
        // ② 单遍扫描调度信号：是否存在"离开本节点"的调度意图，并收集去向目标（去空、去重，与流转记录口径一致）
        List<String> nextTargets = new ArrayList<>();
        boolean leavesNode = false;
        for (KernelSignal signal : nodeResult.signals()) {
            if (!signal.requiresScheduling()) {
                continue;
            }
            leavesNode = true;
            String target = signal.targetNodeKey();
            if (target != null && !target.isBlank() && !nextTargets.contains(target)) {
                nextTargets.add(target);
            }
        }
        // ③ NODE_STARTED：自动节点首次到达（任务数 0 且无用户命令）由 Kernel 补发；
        //   审批节点激活必有任务，STARTED 由运行时自己发，不会走到这里
        if (!hasStarted && command.nodeState().getTaskCount() == 0 && command.commands().isEmpty()) {
            changeSet.addEventChange(new EventChange("NODE_STARTED", instanceId, nodeId,
                    List.of(), Map.of("nodeDefKey", command.token().currentNodeKey())));
        }
        // ④ NODE_COMPLETED：节点发生终态变更（APPROVED/REJECTED/JUMPED…）且未发过 → 补带终态名的完成事件
        if (!hasCompleted && changeSet.getNodeStatusChange() != null) {
            changeSet.addEventChange(new EventChange("NODE_COMPLETED", instanceId, nodeId,
                    List.of(), Map.of("status", changeSet.getNodeStatusChange().newStatus().name())));
        }
        // ⑤ NODE_LEFT：Token 要离开本节点且未发过 → 补携带去向目标列表的离开事件
        //   （三类事件与业务变更同 ChangeSet 批次原子落库，Outbox 语义）
        if (leavesNode && !hasLeft) {
            changeSet.addEventChange(new EventChange("NODE_LEFT", instanceId, nodeId,
                    List.of(), Map.of("next", nextTargets)));
        }
    }

    /**
     * 方法说明：完整调度循环——沿 MOVE 信号自动连跑，派生 Token（FORK / SPAWN_SCOPE）递归激活：
     * dispatch(当前节点) → 若首个信号是 MOVE 且 chainDepth>0 → applyLoopGuard 限次 →
     * buildNextCommand 构造下一节点信封 → 再 dispatch，循环至 MAX_CHAIN_DEPTH(16)。
     * 遇 FORK / SPAWN_SCOPE 时，所有子 Token 各自递归调度到自己的目标节点（并行分支、
     * 子流程、多实例的审批节点因此能自动激活建任务）；审批节点返回"等人处理"（NONE）
     * 或 Join 的 WAITING 时不会自动跟随。
     *
     * 为什么 schedule 是入口而 dispatch 是单步：
     * schedule 对外承诺"一次命令把能自动走完的链走完"，调用方（命令提交器/实例启动）
     * 拿到结果即可落库；dispatch 的循环内部还夹着变量叠加、loopGuard 等横切逻辑，
     * 若暴露给外部调用会迫使每个调用方重复实现，也容易漏掉任一横切点。
     */
    @Override
    public KernelResult schedule(NodeExecutionCommand command) {
        log.debug("Kernel schedule 开始 tokenId={} nodeKey={}",
                command.token().tokenId(), command.token().currentNodeKey());

        // merged：整条链所有节点（含派生分支）的 ChangeSet 合并结果，
        // 最终作为"一次命令"的持久化单元交给 WAL——这是原子性的关键：
        // 审批通过 + 后面 N 个自动节点激活必须一起成功/一起失败。
        ChangeSet merged = new ChangeSet();
        // forkedSink：所有派生 Token 的终点快照（并行分支/子流程的 Token），
        // 提交器会随 ChangeSet 一起落库，崩溃恢复才能重建整棵 Token 树。
        List<ExecutionToken> forkedSink = new ArrayList<>();
        KernelResult result = scheduleBranch(command, merged, forkedSink, MAX_CHAIN_DEPTH);

        log.debug("Kernel schedule 完成 tokenId={} finalNodeKey={} chainDepth={}",
                command.token().tokenId(), result.token().currentNodeKey(), result.signals().size());
        return result;
    }

    /**
     * 方法说明：按定义级流转模式调度。
     *
     * <ul>
     *   <li>SYNC（默认）：委托 {@link #schedule(NodeExecutionCommand)}——整条自动链
     *       作为单个 WAL 单元原子跑完，调用方（HTTP 请求）等待全部完成。</li>
     *   <li>ASYNC：只跑"节点决策"（{@link #scheduleDecision}）——dispatch 当前节点 +
     *       信号解释（MOVE/FORK/SPAWN/Join 推进）后立即停下，把"Token 已推进但节点
     *       未激活"的位置落成激活意图（进 ChangeSet 同一 WAL 记录）。请求随决策单元
     *       返回；下游自动链由异步驱动按段续跑，与本次请求完全解耦。</li>
     * </ul>
     *
     * <p>两种模式共用同一套 dispatch/applySignals 状态机，只改变调度边界与提交粒度，
     * 保证最终状态一致、双路径可对等验证。</p>
     */
    @Override
    public KernelResult schedule(NodeExecutionCommand command, TransitionMode mode) {
        if (mode == TransitionMode.ASYNC) {
            return scheduleDecision(command);
        }
        return schedule(command);
    }

    /**
     * 方法说明：异步模式的"节点决策单元"调度——只跑当前节点一步，不自动流转。
     *
     * <p>为什么在这里停而不是继续跑链：ASYNC 模式下客户端只关心本次操作结果
     * （审批通过/退回/跳转成功），下游激活、建任务、网关分支与请求无关；
     * 决策单元（任务/节点终态 + 路由意图 + 激活意图）原子提交后即可返回，
     * 剩余链由异步驱动消费激活意图后台续跑。</p>
     *
     * <p>意图生成规则：只要 dispatch 产出需要调度的信号（MOVE/FORK/SPAWN，排除
     * JOIN 半汇聚挂起——那是等兄弟分支，不是待激活），就把当前 Token（含派生子
     * Token）所在节点落成激活意图；驱动据此 dispatch 该节点并继续自动段。</p>
     */
    private KernelResult scheduleDecision(NodeExecutionCommand command) {
        KernelResult result = dispatch(command);
        // 只有"需要调度"的信号才需要续跑；JOIN 半汇聚挂起（等人/等分支）不算待激活
        boolean needsContinuation = result.signals().stream()
                .anyMatch(signal -> signal.requiresScheduling()
                        && signal.type() != KernelSignal.SignalType.JOIN);
        if (needsContinuation) {
            Long instanceId = command.nodeState().getInstanceId();
            ChangeSet changeSet = result.changeSet();
            addActivationIntent(changeSet, instanceId, result.token());
            for (ExecutionToken child : result.forkedTokens()) {
                addActivationIntent(changeSet, instanceId, child);
            }
        }
        log.debug("Kernel ASYNC 决策单元完成 nodeKey={} -> currentNodeKey={} plannedActions={}",
                command.token().currentNodeKey(), result.token().currentNodeKey(),
                result.changeSet().getActivationIntents().size());
        return result;
    }

    /** 方法说明：为待激活的 Token 落一条激活意图（预算沿用整段链深上限）。 */
    private void addActivationIntent(ChangeSet changeSet, Long instanceId, ExecutionToken token) {
        if (token == null || token.currentNodeKey() == null || token.currentNodeKey().isBlank()) {
            return;
        }
        changeSet.addActivationIntent(new ActivationIntent(
                instanceId, token.tokenId(), token.currentNodeKey(), MAX_CHAIN_DEPTH));
    }
    /**
     * 方法说明：调度单个 Token 分支——先 dispatch 当前节点，再沿 MOVE 自动流转到"人点"。
     * 所有节点的 ChangeSet 合并进 sink（一次命令 = 一个 WAL 原子单元），派生终态收集进 forkedSink。
     *
     * <pre>
     * dispatch(首节点) ─► 循环（budget 上限，防失控链）每轮三选一：
     *   ① fork 了   → scheduleFork 递归调度全部子 Token（return）
     *   ② 人点      → break（审批等人 NONE / Join 半汇聚挂起——Token 原地等后续命令）
     *   ③ 推进一步   → loopGuard 计次 → 构造下一信封(含未落库变量叠加) → dispatch
     * 循环退出 → budget 耗尽时 Token 已被 MOVE 推进但目标未激活 → 落激活意图（异步驱动续跑锚点）
     * </pre>
     *
     * <p>为什么循环内"派生检查"必须在"人点检查"之前：FORK/SPAWN_SCOPE 产生的子 Token
     * 是"新开始的分支"，必须优先递归调度到各自的等人节点（否则并行/子流程永远建不出任务）；
     * 而 shouldAutoFollow 只认 MOVE，若先判会直接退出循环、漏掉派生。</p>
     */
    private KernelResult scheduleBranch(NodeExecutionCommand command, ChangeSet sink,
                                               List<ExecutionToken> forkedSink, int budget) {
        KernelResult result = dispatch(command);
        sink.merge(result.changeSet());
        // 实例已终止（ROOT END / 撤回等）：不再自动流转，也不再派生/调度剩余分支。
        // 否则同一命令内后续分支会继续建任务/产生副作用，虽然落库时会被终态作废，但外部副作用已不可撤销。
        if (instanceTerminated(sink)) {
            return withSinks(result, sink, forkedSink);
        }
        // sourceNodeKey：记录当前步 dispatch 之前的节点，用于 applyLoopGuard 区分“同节点自环”与“跨节点流转”
        String sourceNodeKey = command.token().currentNodeKey();
        // chainNodeVisits：记录本条自动调度链内各节点访问次数，用于拦截多节点自动环（A -> B -> A）
        Map<String, Integer> chainNodeVisits = new HashMap<>();
        chainNodeVisits.put(sourceNodeKey, 1);
        for (int depth = 0; depth < budget; depth++) {
            // ① 派生优先：把 fork 出的子 Token 交给 scheduleFork，剩余预算 = budget - depth
            if (!result.forkedTokens().isEmpty()) {
                return scheduleFork(result, command, sink, forkedSink, budget - depth);
            }
            // ② 人点停止：无 MOVE 语义（等人/汇聚挂起），Token 停在当前节点
            if (!shouldAutoFollow(result)) {
                break;
            }
            // ③ 推进一步：loopGuard 仅对真实自环/单链重复回流计次，跨不同普通节点不累加 →
            //    构造下一信封并叠加未落库变量（审批改量 + 同链路网关按新值路由的关键）
            KernelSignal primary = result.signals().getFirst();
            ExecutionToken guarded = applyLoopGuard(sourceNodeKey, result.token(), command.compiledDefinition(), chainNodeVisits);
            NodeExecutionCommand nextCommand = mergePendingFormVariables(
                    buildNextCommand(guarded, primary, command), sink);
            if (nextCommand == null) {
                // 死链兜底（MOVE 目标为空，几乎不可达）：携带 loopGuard 更新后的快照停止
                result = withToken(result, guarded);
                log.debug("Kernel schedule 无法构造下一命令停止 depth={}", depth);
                break;
            }
            log.debug("Kernel schedule 自动流转 depth={} nodeKey={} -> nextNodeKey={}",
                    depth, sourceNodeKey, primary.targetNodeKey());
            sourceNodeKey = nextCommand.token().currentNodeKey();
            result = dispatch(nextCommand);
            sink.merge(result.changeSet());
            if (instanceTerminated(sink)) {
                return withSinks(result, sink, forkedSink);
            }
        }
        // ④ 链深耗尽锚点：budget 用尽时 Token 已被 MOVE 推进但目标节点未激活（未执行、未建任务）
        //    → 落激活意图（与本次变更同一 WAL 记录），异步驱动据此续跑下一段；停在"人点"时不产生意图
        if (hasPendingMove(result)) {
            addActivationIntent(sink, command.nodeState().getInstanceId(), result.token());
        }
        return withSinks(result, sink, forkedSink);
    }

    /** 方法说明：仅替换 Token 快照，其余结果字段原样保留（loopGuard 后死链停止的兜底路径）。 */
    private KernelResult withToken(KernelResult result, ExecutionToken token) {
        return new KernelResult(token, result.forkedTokens(), result.changeSet(),
                result.signals(), result.parentToken(), result.scopeCompletion());
    }

    /** 方法说明：组装分支调度终态——主 Token + 派生 Token 终点列表 + 合并后的总变更集。 */
    private KernelResult withSinks(KernelResult result, ChangeSet sink,
                                          List<ExecutionToken> forkedSink) {
        return new KernelResult(result.token(), forkedSink, sink,
                result.signals(), result.parentToken(), result.scopeCompletion());
    }

    /** 方法说明：判断本命令累计的 ChangeSet 是否已将实例置为终态（ROOT END / 撤回等）。 */
    private boolean instanceTerminated(ChangeSet changeSet) {
        if (changeSet == null) {
            return false;
        }
        InstanceStatusChange change = changeSet.getInstanceStatusChange();
        return change != null && !"RUNNING".equalsIgnoreCase(change.newStatus());
    }

    /** 方法说明：判断调度结果是否携带"已推进但未激活"的 MOVE 信号（链深耗尽场景）。
     * 停在人点（NONE/非 MOVE 信号）或目标节点与 Token 当前位置不一致时不算待激活。 */
    private boolean hasPendingMove(KernelResult result) {
        return result.signals().stream().anyMatch(signal ->
                signal.requiresScheduling()
                        && signal.type() == KernelSignal.SignalType.MOVE
                        && signal.targetNodeKey() != null
                        && signal.targetNodeKey().equals(result.token().currentNodeKey()));
    }

    /**
     * 方法说明：调度派生分支——FORK / SPAWN_SCOPE 产生的所有子 Token 各自递归调度，
     * 第一个子分支终点作为主结果 Token，其余全部收集为派生 Token 终点。
     * 子分支预算取派生信号的 chainDepth，避免失控链路耗尽 Worker。
     *
     * 为什么"第一个子分支"作为主结果：调用方（提交器）用 result.token() 定位
     * "本命令 Token 最终在哪"，多分支时没有天然主分支，取第一个约定即可；
     * 其余分支通过 forkedTokens 单独落库，语义上都是平等的。
     */
    private KernelResult scheduleFork(KernelResult result, NodeExecutionCommand command,
                                             ChangeSet sink, List<ExecutionToken> forkedSink, int budget) {
        // 子分支能自动走多远由派生信号的 chainDepth 决定：
        // 并行网关 fork 后每个分支的默认链深 8，子流程 spawn 后同理；
        // 直接沿用信号深度而非固定值，是为了让"链深配置"在派生场景也生效。
        int forkDepth = result.signals().stream()
                .filter(signal -> signal.type() == KernelSignal.SignalType.FORK
                        || signal.type() == KernelSignal.SignalType.SPAWN_SCOPE)
                .mapToInt(KernelSignal::chainDepth)
                .max().orElse(0);
        int childBudget = forkDepth > 0 ? Math.min(budget, forkDepth) : Math.min(budget, 1);

        List<ExecutionToken> allChildren = new ArrayList<>();
        // result.token() 与 forkedTokens() 可能指向同一 Token（SPAWN_SCOPE 场景），
        // 去重避免子流程被重复调度（重复激活会创建两批任务）。
        for (ExecutionToken child : result.forkedTokens()) {
            boolean duplicate = result.token() != null && child.tokenId() == result.token().tokenId();
            if (!duplicate) {
                allChildren.add(child);
            }
        }
        if (result.token() != null) {
            allChildren.addFirst(result.token());
        }

        List<ExecutionToken> terminals = new ArrayList<>();
        ExecutionToken collectedParent = result.parentToken();
        for (ExecutionToken child : allChildren) {
            // 前序分支已把实例置为终态：剩余子分支不再激活/建任务。
            // 但仍要把它们的初始快照落成 CANCELED，避免 fork 父 Token 的 childTokenIds
            // 指向数据库里根本不存在的子 Token（恢复/排障会看到悬空血缘）。
            if (instanceTerminated(sink)) {
                sink.addTokenSnapshot(child.withTokenState(TokenState.CANCELED));
                continue;
            }
            NodeExecutionCommand childCommand = buildBranchCommand(child, command);
            // 与主链路一致：派生分支也叠加本调度链累计的未落库变量与动态指派，保证分支内网关/条件/审批人用最新状态
            childCommand = mergePendingFormVariables(childCommand, sink);
            KernelResult childResult = scheduleBranch(childCommand, sink, new ArrayList<>(), childBudget);
            // 子分支调度可能产生自己的父 Token（SPAWN_SCOPE 的宿主分支 Token），
            // 必须收集进快照，否则子流程完成后 prepareParentScopeUpdate 找不到父 Token。
            if (childResult.parentToken() != null
                    && (collectedParent == null
                    || collectedParent.tokenId() != childResult.parentToken().tokenId())) {
                if (collectedParent != null) {
                    sink.addTokenSnapshot(childResult.parentToken());
                } else {
                    collectedParent = childResult.parentToken();
                }
            }
            terminals.addAll(childResult.forkedTokens());
            terminals.add(childResult.token());
            log.debug("Kernel 派生分支调度完成 childTokenId={} finalNodeKey={}",
                    child.tokenId(), childResult.token().currentNodeKey());
        }
        ExecutionToken firstTerminal = terminals.isEmpty() ? result.token() : terminals.remove(0);
        forkedSink.addAll(terminals);
        return new KernelResult(firstTerminal, forkedSink, sink,
                result.signals(), collectedParent, result.scopeCompletion());
    }

    /**
     * 方法说明：为派生子 Token 构造执行命令，目标节点取子 Token 当前位置。
     *
     * 为什么用 freshInit 建新 NodeState：子分支到达的是"全新激活"的节点，
     * 没有历史任务/版本状态，从零初始化（与 start 流程一致）；
     * 节点聚合 ID 用 nodeIdFor(token, nodeKey) 确定性派生，保证重启后
     * 同一 (tokenId, nodeKey) 永远得到同一节点 ID，恢复不漂移。
     */
    private NodeExecutionCommand buildBranchCommand(ExecutionToken token, NodeExecutionCommand previous) {
        NodeState nextState = NodeState.freshInit(
                previous.nodeState().getInstanceId(),
                nodeIdFor(token, token.currentNodeKey()),
                token.currentNodeKey(),
                1);
        return new NodeExecutionCommand(
                token,
                nextState,
                List.of(),
                previous.variables(),
                previous.compiledDefinition(),
                previous.nodeDefinitionProvider(),
                previous.overrides());
    }

    /**
     * 方法说明：按编译制品限制自动循环次数，防止坏流程定义耗尽 Worker。
     *
     * <p>为什么必须区分 {@code sourceNodeKey == targetNodeKey}（自环）与跨节点推进：</p>
     * <ul>
     *   <li>同节点自环（{@code source == target}）：沿用持久化在 Token 上的 {@code loopCounter} 累加，
     *       既防自动自环死循环，也支持审批节点跨多次人工命令自环限次；超过 {@code guard} 抛 WF-2201。</li>
     *   <li>跨节点移动（{@code source != target}）：历史定义可能给连续多个普通节点都写入了默认
     *       {@code loopGuard > 0}，线性流转绝不能跨节点累加 {@code loopCounter}；仅通过单链访问表
     *       {@code chainNodeVisits} 拦截同一自动调度链内的多节点环（{@code visitCount - 1 > guard}），
     *       并将 {@code token.loopCounter} 清零（顺便自愈存量被旧 Bug 污染的在途实例）。</li>
     * </ul>
     */
    private ExecutionToken applyLoopGuard(String sourceNodeKey, ExecutionToken token,
                                          CompiledDefinition commandDefinition,
                                          Map<String, Integer> chainNodeVisits) {
        String targetNodeKey = token.currentNodeKey();
        int guard = 0;
        CompiledDefinition definition = commandDefinition != null ? commandDefinition : compiledDefinition;
        if (definition != null) {
            guard = definition.graph().node(targetNodeKey)
                    .map(node -> node.loopGuard()).orElse(0);
        }
        if (guard <= 0) {
            // 非自环节点：loopCounter 本就是 0 时直接复用原快照，避免每次自动流转都 new 一个 record
            return token.loopCounter() == 0 ? token : token.withLoopCounter(0);
        }
        boolean isSelfLoop = targetNodeKey != null && targetNodeKey.equals(sourceNodeKey);
        if (isSelfLoop) {
            int nextCount = token.loopCounter() + 1;
            if (nextCount > guard) {
                throw new LoopGuardExceededException(
                        "loop guard exceeded nodeKey=" + targetNodeKey
                                + " tokenId=" + token.tokenId() + " guard=" + guard);
            }
            return token.withLoopCounter(nextCount);
        }
        // 跨节点推进：按单条自动调度链内的重复访问次数校验多节点自动环（首访不计入回流次数）
        int visitCount = chainNodeVisits.merge(targetNodeKey, 1, Integer::sum);
        if (visitCount - 1 > guard) {
            throw new LoopGuardExceededException(
                    "loop guard exceeded nodeKey=" + targetNodeKey
                            + " tokenId=" + token.tokenId() + " guard=" + guard);
        }
        return token.loopCounter() == 0 ? token : token.withLoopCounter(0);
    }

    /**
     * 方法说明：把本批次未落库的新增流程变量叠加进下一节点命令，返回（必要时）重建的命令。
     * nextCommand 为 null（死链兜底）时直接返回 null，由调用方停止自动流转。
     *
     * 为什么需要叠加：同一调度批次里审批通过时改的变量尚未落库，而紧随其后的网关求值
     * 依赖"最新帧"；不叠加会用旧变量判分支（审批改量 + 同链路网关条件失效）。
     * 为什么收敛为公共方法：主链（scheduleBranch）与派生分支（scheduleFork）都要做同一件事，
     * 抽出避免两处重复实现，保证两条路径的变量叠加逻辑完全一致。
     */
    private NodeExecutionCommand mergePendingFormVariables(NodeExecutionCommand nextCommand, ChangeSet changeSet) {
        if (nextCommand == null) {
            return null;
        }
        Map<String, FormVariableChange> formVarChanges = changeSet.getFormVarChanges();
        String startNodeKey = nextCommand.compiledDefinition() == null
                ? null : nextCommand.compiledDefinition().startNodeKey();
        RuntimeExecutionOverrides mergedOverrides = nextCommand.overrides().withMergedChanges(
                changeSet, nextCommand.token().tokenId(), nextCommand.token().currentNodeKey(), startNodeKey);
        boolean varsChanged = !formVarChanges.isEmpty();
        boolean overridesChanged = mergedOverrides != nextCommand.overrides();
        if (!varsChanged && !overridesChanged) {
            return nextCommand;
        }
        Map<String, Object> mergedVariables = nextCommand.variables();
        if (varsChanged) {
            mergedVariables = new HashMap<>(nextCommand.variables());
            final Map<String, Object> target = mergedVariables;
            // FormVariableChange.newValue() 经 VariableCodec 统一 JSON 编码，合入下游变量帧时必须解码还原原始类型
            // （否则字符串 "HIGH" 会变成带引号的 "\"HIGH\""，导致同链下游网关 FEEL 条件误判）。
            formVarChanges.forEach((key, change) -> target.put(key, VariableCodec.decode(change.newValue())));
        }
        return new NodeExecutionCommand(
                nextCommand.token(), nextCommand.nodeState(), nextCommand.commands(),
                mergedVariables, nextCommand.compiledDefinition(), nextCommand.nodeDefinitionProvider(),
                mergedOverrides);
    }

    /**
     * 方法说明：按当前命令选择 NodeExecutor（选执行器）：
     * 先问可选的 nodeExecutorResolver（自定义 SPI），命中返回对应执行器；
     * 未命中或未配置时回退默认 nodeExecutor（生产为 DefinitionScopedNodeExecutorRouter）。
     *
     * 为什么需要回退而不是 fail：老代码/简单装配只有单一审批运行时，
     * 解析器是可选项（向后兼容）；回退审批运行时保证审批节点永远可用，
     * 网关等专用类型则由默认 Router 显式接管（其内部 fail-closed 保护自动节点）。
     */
    private NodeExecutor resolveExecutor(NodeExecutionCommand command) {
        if (nodeExecutorResolver != null) {
            String nodeKey = command.token().currentNodeKey();
            NodeExecutor resolved = nodeExecutorResolver.resolve(command);
            if (resolved != null) {
                log.debug("Kernel 路由命中 resolver nodeKey={}", nodeKey);
                return resolved;
            }
            log.debug("Kernel 路由未命中 resolver，回退默认运行时 nodeKey={}", nodeKey);
        }
        return nodeExecutor;
    }

    /**
     * 方法说明：解释节点返回的 KernelSignal，推进 Token（Kernel 的核心一步）：
     * - MOVE：Token.moveTo 走到下一节点；
     * - FORK：executionTokenManager.fork 派生并行子 Token（当前 Token 变首个子，其余进 forkedTokens）；
     * - SPAWN_SCOPE：executionTokenManager.spawnScope 创建子作用域 Token（子流程 / 多实例）；
     * - JOIN：applyJoin 记入半汇聚集合，满足阈值后 executionTokenManager.merge 合并分支。
     *
     * 为什么把"信号→Token 动作"集中在一个方法：这是 Token 树唯一的变更点，
     * 所有派生/移动/汇聚都在这里发生，配合不可变 ExecutionToken 快照，
     * 任何动作失败都不会污染已确认状态（重试只基于旧快照重新派生）。
     */
    private KernelResult applySignals(NodeExecutionCommand command, NodeExecutionResult nodeResult) {
        ExecutionToken token = command.token();
        long instanceId = command.nodeState().getInstanceId();
        ExecutionToken parentToken = null;
        List<ExecutionToken> forkedChildren = List.of();
        // 信号列表可替换：Join 汇聚完成后信号需转成 MOVE 才能触发自动流转（shouldAutoFollow 只认 MOVE）
        List<KernelSignal> effectiveSignals = new ArrayList<>(nodeResult.signals());

        for (int i = 0; i < effectiveSignals.size(); i++) {
            KernelSignal signal = effectiveSignals.get(i);
            // NONE/无调度语义的信号（审批等人、Join 半汇聚挂起）不推进 Token，直接跳过
            if (!signal.requiresScheduling()) {
                continue;
            }
            if (signal.type() == KernelSignal.SignalType.FORK) {
                ForkResult fork = executionTokenManager.fork(token, signal.forkTargetNodeKeys(), signal.scopeType());
                parentToken = fork.parent();
                List<ExecutionToken> children = fork.children();
                if (!children.isEmpty()) {
                    // 网关类 fork：登记汇聚信息（expectedCount = 实际派生分支数，运行时动态确定），
                    // join 到达时从子分支的父 Token ID 反查。普通扇出/多实例 scope 不登记（expectedJoinCount=0）。
                    if (signal.expectedJoinCount() > 0) {
                        forkGroups.put(token.tokenId(), new ForkGroupInfo(signal.expectedJoinCount(), 0));
                        List<Long> childIds = children.stream().map(ExecutionToken::tokenId).toList();
                        forkMetaByTokenId.put(token.tokenId(), new ForkMeta(
                                token.parentTokenId(),
                                token.currentNodeKey(),
                                signal.forkTargetNodeKeys() == null ? List.of() : List.copyOf(signal.forkTargetNodeKeys()),
                                childIds));
                        // 与 Token 快照同一 ChangeSet 落库：重启后 Join 仍能拿到实际派生分支数，
                        // 不能退回编译期静态入边数（条件分支未命中会永久等不满）。
                        nodeResult.changeSet().addForkGroupChange(new ForkGroupChange(
                                instanceId, token.tokenId(), signal.expectedJoinCount(), 0));
                        log.debug("Kernel 网关 Fork 登记 forkGroupId={} outerParentId={} nodeKey={} expectedCount={}",
                                token.tokenId(), token.parentTokenId(), token.currentNodeKey(),
                                signal.expectedJoinCount());
                    }
                    // 当前 Token 继续担任"第一个分支"，其余分支进 forkedChildren
                    // 交给 scheduleFork 递归激活——这是并行语义：所有分支必须同时活跃。
                    token = children.getFirst();
                    forkedChildren = children.subList(1, children.size());
                    // 每 fork/汇聚一条；高吞吐下 INFO 放大日志 I/O，排障用 DEBUG（恢复类事件仍 INFO）
                    log.debug("Kernel Fork 完成 parentTokenId={} childCount={}",
                            command.token().tokenId(), children.size());
                }
            } else if (signal.type() == KernelSignal.SignalType.SPAWN_SCOPE) {
                ScopeType scopeType = signal.scopeType() == null ? ScopeType.SUB_PROCESS : signal.scopeType();
                ExecutionToken parent = token;
                token = executionTokenManager.spawnScope(parent, scopeType, signal.targetNodeKey());
                // 父 Token 挂上子 Token ID（children 列表），
                // 恢复时据此重建"父等待子完成"的树结构（prepareParentScopeUpdate 依赖它）。
                parentToken = parent.withChildren(appendChild(parent.childTokenIds(), token.tokenId()));
                forkedChildren = List.of(token);
                log.debug("Kernel Scope Spawn 完成 parentTokenId={} childTokenId={} nodeKey={}",
                        command.token().tokenId(), token.tokenId(), token.currentNodeKey());
            } else if (signal.type() == KernelSignal.SignalType.JOIN) {
                token = applyJoin(token, signal, command, nodeResult.changeSet());
                String joinKey = instanceId + ":" + signal.targetNodeKey();
                // 汇聚已完成收敛或判定为单分支直通（均非 WAITING）→ 移到 Join 下一跳并转 MOVE 信号继续自动流转，
                // 否则 merge 产物停在 Join 节点或直通分支无法穿过，流程永久挂起
                if (token.tokenState() != TokenState.WAITING) {
                    String nextNodeKey = nextAfterJoin(signal.targetNodeKey(), command);
                    if (nextNodeKey != null && !nextNodeKey.isBlank()) {
                        token = token.moveTo(nextNodeKey);
                        // Join 信号自身 chainDepth=0，汇聚后至少留 1 步让 Token 激活下一节点
                        effectiveSignals.set(i, KernelSignal.moveTo(nextNodeKey,
                                Math.max(signal.chainDepth(), 1)));
                        log.debug("Kernel Join 推进完成 joinKey={} 继续流转 -> nextNodeKey={}",
                                joinKey, nextNodeKey);
                    }
                }
            } else {
                // MOVE：推进 Token 光标到目标节点；若先前因等待子流程/挂起而处于 WAITING，
                // 离开等待节点即恢复 ACTIVE，避免下游排他网关或审批节点永久残留 WAITING 态。
                log.debug("Kernel Move tokenId={} {} -> {}",
                        token.tokenId(), token.currentNodeKey(), signal.targetNodeKey());
                token = token.moveTo(signal.targetNodeKey());
                if (token.tokenState() == TokenState.WAITING) {
                    token = token.withTokenState(TokenState.ACTIVE);
                }
            }
        }
        return new KernelResult(token, forkedChildren, nodeResult.changeSet(), effectiveSignals, parentToken, null);
    }

    /**
     * 方法说明：解析 Join 节点的下一跳节点 key（取编译图出边第一个目标）。
     *
     * 为什么取"第一个"出边：Join 网关的静态语义是"汇聚完成后走唯一继续路径"，
     * 定义上只有一条 APPROVED 出边（GraphOptimize 保证），取第一个即语义正确；
     * 不取 jump 表是因为这里只需要"继续往哪走"，不涉及条件路由。
     */
    private String nextAfterJoin(String joinNodeKey, NodeExecutionCommand command) {
        CompiledDefinition definition = command.compiledDefinition() != null
                ? command.compiledDefinition()
                : compiledDefinition;
        if (definition == null) {
            return null;
        }
        return RouteTableReader.unconditionalTarget(joinNodeKey, definition.routeTable()).orElse(null);
    }

    /** 方法说明：向不可变父 Token 快照追加新 Scope 子节点，保持父子树可恢复。
     * 为什么复制新列表而不是直接改：ExecutionToken 是不可变 record，
     * 追加子节点必须生成新快照（旧快照仍可被并发读，无锁安全）。 */
    private List<Long> appendChild(List<Long> existing, long childTokenId) {
        List<Long> children = new ArrayList<>(existing == null ? List.of() : existing);
        children.add(childTokenId);
        return children;
    }

    /**
     * 方法说明：处理 JOIN 信号——并行汇聚的核心：
     * 1. joinKey = instanceId:targetNodeKey（带实例前缀，防跨实例污染）；
     * 2. 当前 Token ID 记入 arrived 集合，并写 JoinArrivalChange 到 ChangeSet（持久化，供崩溃恢复）；
     * 3. arrived >= required（信号或 JoinDependency 表）→ 清空集合 + 记 JoinArrivalRemoval
     *    → executionTokenManager.merge 合并所有到达分支为一个新 Token；
     * 4. 未达阈值 → Token moveTo(join 节点) 并置 WAITING，挂起等兄弟。
     *
     * 为什么半汇聚既在内存又在 ChangeSet：内存集合负责热路径 O(1) 判定；
     * JoinArrivalChange/Removal 随 WAL 落库，崩溃恢复后 RecoveryOrchestrator
     * 用 seedJoinArrival 重建集合——两者缺一不可（只留内存丢状态，只留 WAL 热路径慢）。
     */
    private ExecutionToken applyJoin(ExecutionToken token, KernelSignal signal,
                                       NodeExecutionCommand command, ChangeSet changeSet) {
        maybeCleanupStaleJoins();
        long instanceId = command.nodeState().getInstanceId();
        // Join key 必须带实例维度，避免不同实例的汇聚互相污染
        String joinKey = instanceId + ":" + signal.targetNodeKey();
        ForkGroupInfo forkGroup = forkGroupFor(token);
        Long forkTokenId = token.parentTokenId();
        ForkMeta meta = forkGroup == null ? null : resolveForkMeta(forkTokenId);
        // 拓扑校验：仅当当前分支确实可到达该 Join、且同一 fork 组内其余分支均不可到达该 Join
        // （即 reachable == 1 且当前分支自身可达，如排他分支或仅命中 1 路的包容网关对应的内部 Join）时，
        // 说明该 Join 并非属于 forkTokenId 的汇聚点，应直接放行当前 Token（保留其 parentTokenId 归属外层 fork）。
        // 对于因路由表缺失（如精简测试图未画 p2->join）导致的 reachable == 1，不得误直通。
        if (forkGroup != null && meta != null
                && isStrictSingleBranchInnerJoin(meta, signal.targetNodeKey(), command)) {
            log.debug("Kernel Join 单分支直通 joinKey={} forkTokenId={} tokenId={}",
                    joinKey, forkTokenId, token.tokenId());
            return token.tokenState() == TokenState.WAITING
                    ? token.withTokenState(TokenState.ACTIVE)
                    : token;
        }
        int required = resolveRequiredJoinCount(token, signal, command);
        Set<Long> arrived = joinArrivals.computeIfAbsent(joinKey, k -> ConcurrentHashMap.newKeySet());
        arrived.add(token.tokenId());
        joinArrivalUpdatedAt.put(joinKey, System.currentTimeMillis());
        // 持久化到达事件，供崩溃恢复重建半汇聚状态
        changeSet.getJoinArrivals().add(new JoinArrivalChange(instanceId, signal.targetNodeKey(), token.tokenId()));

        log.debug("Kernel Join 到达 joinKey={} arrived={} required={} tokenId={} forkTokenId={}",
                joinKey, arrived.size(), required, token.tokenId(), forkTokenId);

        if (arrived.size() >= required) {
            log.debug("Kernel Join 满足阈值，开始汇聚 joinKey={} arrived={} forkTokenId={}",
                    joinKey, arrived.size(), forkTokenId);
            joinArrivals.remove(joinKey);
            joinArrivalUpdatedAt.remove(joinKey);
            if (forkGroup != null) {
                // 网关 fork 组：记录该汇聚已收齐，后续回签/跳转重走的分支到达直接穿过
                completedJoins.add(joinKey);
                // 收敛后配额与元数据不再需要：内存立即移除、持久化行随同一 ChangeSet 删除，
                // 表只保留在途 fork 组。后续重走分支由 completedJoins 直接放行。
                if (forkTokenId != null) {
                    forkGroups.remove(forkTokenId);
                    forkMetaByTokenId.remove(forkTokenId);
                    changeSet.addForkGroupRemoval(new ForkGroupRemoval(instanceId, forkTokenId));
                }
            }
            // 记录本次汇聚已完成：回签/跳转重走产生的后续到达应直接穿过 join，
            // 若重新创建半汇聚集合会让多余 Token 永远挂起。
            // 注意：普通扇出（forkGroup==null）每个到达即"穿过"，不重复标记 completedJoins，
            // 否则普通扇出的多分支都要经 join 时会因 completedJoins 误判而直接穿过而不汇聚。
            // 网关分支才标记 completedJoins 保证后续重走的分支经 join 直接穿过。
            // 同一变更集内记录清理事件（含全部到达 ID），保证崩溃恢复后不残留过期半汇聚
            changeSet.getJoinArrivalRemovals().add(
                    new JoinArrivalRemoval(instanceId, signal.targetNodeKey(), List.copyOf(arrived)));
            List<ExecutionToken> toMerge = new ArrayList<>();
            for (Long id : arrived) {
                ExecutionToken arrivedToken = token.tokenId() == id
                        ? token
                        : ExecutionToken.child(id, forkTokenId != null ? forkTokenId : id,
                                signal.targetNodeKey(), token.scopeType(),
                                token.processDefId(), token.definitionVersion());
                toMerge.add(arrivedToken);
            }
            // 参与汇聚的原始分支 Token 全部终态化（快照随同一 ChangeSet 落库）：
            // merge 只创建合并产物，若不终态原 Token，root 父 Token 会永远等待永不完成的旧分支。
            for (Long id : arrived) {
                ExecutionToken completedToken = ExecutionToken.child(
                                id, forkTokenId != null ? forkTokenId : id,
                                signal.targetNodeKey(), token.scopeType(),
                                token.processDefId(), token.definitionVersion())
                        .withTokenState(TokenState.COMPLETED);
                changeSet.addTokenSnapshot(completedToken);
            }
            ExecutionToken merged = executionTokenManager.merge(toMerge, signal.targetNodeKey());
            // 嵌套 Fork-Join 关键修复：内层汇聚完成后，合并产物必须重新挂回外层父 Token，
            // 否则后续进入外层 Join 时会因内层 forkGroup 已删除而退化为 required=1 提前放行。
            if (forkGroup != null && meta != null && meta.outerParentTokenId() != null) {
                long outerParentId = meta.outerParentTokenId();
                merged = ExecutionToken.child(
                        merged.tokenId(),
                        outerParentId,
                        signal.targetNodeKey(),
                        merged.scopeType(),
                        merged.processDefId(),
                        merged.definitionVersion());
                // 同时显式终态化内层网关锚点 Token，确保外层网关的全部直接子分支能顺利收口到 COMPLETED
                if (forkTokenId != null && meta.forkNodeKey() != null && !meta.forkNodeKey().isBlank()) {
                    ExecutionToken anchorCompleted = new ExecutionToken(
                            forkTokenId,
                            outerParentId,
                            meta.childTokenIds().isEmpty() ? List.copyOf(arrived) : meta.childTokenIds(),
                            meta.forkNodeKey(),
                            TokenState.COMPLETED,
                            token.scopeType(),
                            0,
                            0,
                            token.processDefId(),
                            token.definitionVersion());
                    changeSet.addTokenSnapshot(anchorCompleted);
                }
                log.debug("Kernel 嵌套 Join 合并并回挂外层父 Token joinKey={} innerFork={} outerParent={} mergedToken={}",
                        joinKey, forkTokenId, outerParentId, merged.tokenId());
            }
            return merged;
        }
        // 未达阈值：本分支 Token 停到 Join 节点并挂起（WAITING），
        // 等待其余分支到达；WAITING 状态会让实例终态判定（全部 COMPLETED）保持不满足。
        return token.moveTo(signal.targetNodeKey()).withTokenState(TokenState.WAITING);
    }

    /**
     * 方法说明：恢复编排重建 Join 半汇聚状态，幂等且不触发阈值判定。
     *
     * 为什么恢复时"只加不判"：崩溃恢复重放的是已确认的到达事件，此时可能已满足阈值；
     * 若在恢复过程中触发 merge，会与后续正常到达重复合并。恢复只把集合补回内存，
     * 后续真实到达信号才走完整判定，保证收敛一次且仅一次。
     */
    @Override
    public void seedJoinArrival(Long instanceId, String joinNodeKey, long tokenId) {
        String joinKey = instanceId + ":" + joinNodeKey;
        Set<Long> arrived = joinArrivals.computeIfAbsent(joinKey, k -> ConcurrentHashMap.newKeySet());
        joinArrivalUpdatedAt.put(joinKey, System.currentTimeMillis());
        if (arrived.add(tokenId)) {
            log.debug("Kernel 恢复 Join 半汇聚 instanceId={} joinNodeKey={} tokenId={} arrived={}",
                    instanceId, joinNodeKey, tokenId, arrived.size());
        }
    }

    /**
     * 方法说明：撤回未收敛分支到达时，从内存半汇聚集合移除指定 Token ID；若集合清空则删键。
     */
    public void removeJoinArrival(Long instanceId, String joinNodeKey, long tokenId) {
        if (instanceId == null || joinNodeKey == null) {
            return;
        }
        String joinKey = instanceId + ":" + joinNodeKey;
        joinArrivals.computeIfPresent(joinKey, (k, arrived) -> {
            arrived.remove(tokenId);
            if (arrived.isEmpty()) {
                joinArrivalUpdatedAt.remove(k);
                return null;
            }
            return arrived;
        });
    }

    /**
     * 方法说明：判断指定实例与 Join 节点的并行汇聚是否已完成放行（用于撤回前并发兜底校验）。
     */
    public boolean isJoinCompleted(Long instanceId, String joinNodeKey) {
        if (instanceId == null || joinNodeKey == null) {
            return false;
        }
        return completedJoins.contains(instanceId + ":" + joinNodeKey);
    }

    /**
     * 方法说明：判断指定实例在汇聚节点是否仍存在某分支 Token 的未放行到达记录（重启后由 join_arrival + WAL 恢复）。
     */
    public boolean hasJoinArrival(Long instanceId, String joinNodeKey, long tokenId) {
        if (instanceId == null || joinNodeKey == null) {
            return false;
        }
        Set<Long> arrived = joinArrivals.get(instanceId + ":" + joinNodeKey);
        return arrived != null && arrived.contains(tokenId);
    }

    /**
     * 方法说明：恢复编排重建网关 fork 组（expectedCount / droppedCount）。
     *
     * <p>幂等且不覆盖在线值：恢复只在启动阶段调用，用 putIfAbsent 防止极端并发下
     * 用 DB 旧值覆盖刚登记的新配额。配额本身与 Token 快照同 WAL 提交，恢复后
     * Join 的 required 计算与崩溃前一致。</p>
     */
    @Override
    public void seedForkGroup(long forkTokenId, int expectedCount, int droppedCount) {
        if (forkTokenId <= 0) {
            throw new IllegalArgumentException("forkTokenId must be positive");
        }
        ForkGroupInfo info = new ForkGroupInfo(expectedCount, droppedCount);
        if (forkGroups.putIfAbsent(forkTokenId, info) == null) {
            log.debug("Kernel 恢复 fork 组 forkTokenId={} expectedCount={} droppedCount={}",
                    forkTokenId, expectedCount, droppedCount);
        }
    }

    /** 方法说明：注入可选 Token 仓库，用于在未预热元数据时兜底查询 fork 锚点 Token 的外层父 ID 与节点 key。 */
    public void setExecutionTokenRepository(ExecutionTokenRepository executionTokenRepository) {
        this.executionTokenRepository = executionTokenRepository;
    }

    /**
     * 方法说明：恢复编排重建网关 fork 组元数据（外层父 Token 与网关节点 key），支持嵌套 Fork-Join 崩溃恢复。
     */
    @Override
    public void seedForkGroupMeta(long forkTokenId, Long outerParentTokenId, String forkNodeKey) {
        if (forkTokenId <= 0) {
            return;
        }
        forkMetaByTokenId.putIfAbsent(forkTokenId, new ForkMeta(outerParentTokenId, forkNodeKey, List.of(), List.of()));
    }

    /** 方法说明：解析 fork 组的元数据；内存未命中时尝试从可选 Token 仓库兜底回查并缓存。 */
    private ForkMeta resolveForkMeta(Long forkTokenId) {
        if (forkTokenId == null || forkTokenId <= 0) {
            return null;
        }
        ForkMeta cached = forkMetaByTokenId.get(forkTokenId);
        if (cached != null) {
            return cached;
        }
        ExecutionTokenRepository repo = this.executionTokenRepository;
        if (repo == null) {
            return null;
        }
        return repo.findById(forkTokenId).map(stored -> {
            ExecutionToken anchor = stored.token();
            ForkMeta loaded = new ForkMeta(
                    anchor.parentTokenId(),
                    anchor.currentNodeKey(),
                    List.of(),
                    anchor.childTokenIds());
            forkMetaByTokenId.putIfAbsent(forkTokenId, loaded);
            return loaded;
        }).orElse(null);
    }

    /**
     * 方法说明：严格判定目标 Join 是否为当前 fork 某一条分支的“内部单分支 Join”。
     *
     * <p>只有同时满足以下条件才返回 true（直通放行，不消耗外层 fork 组）：
     * 1. fork 组的派生分支数 > 1；
     * 2. 所有派生分支均可沿非驳回边到达某处（无缺失路由表的悬空死胡同分支——兼容精简测试图）；
     * 3. 恰好只有 1 条派生分支可到达 {@code joinNodeKey}。</p>
     */
    private boolean isStrictSingleBranchInnerJoin(ForkMeta meta, String joinNodeKey, NodeExecutionCommand command) {
        if (meta == null || joinNodeKey == null || joinNodeKey.isBlank()) {
            return false;
        }
        CompiledDefinition definition = command != null && command.compiledDefinition() != null
                ? command.compiledDefinition()
                : compiledDefinition;
        if (definition == null || definition.routeTable() == null) {
            return false;
        }
        List<String> targets = meta.forkedTargets();
        if (targets == null || targets.isEmpty()) {
            if (meta.forkNodeKey() == null || meta.forkNodeKey().isBlank()) {
                return false;
            }
            targets = definition.routeTable().outgoing(meta.forkNodeKey()).stream()
                    .filter(edge -> !edge.isReject())
                    .map(Edge::targetNodeKey)
                    .toList();
        }
        if (targets.size() <= 1) {
            return false;
        }
        int reachable = 0;
        for (String startTarget : targets) {
            if (canReachNode(definition, startTarget, joinNodeKey, meta.forkNodeKey())) {
                reachable++;
                if (reachable > 1) {
                    return false;
                }
            } else if (definition.routeTable().outgoing(startTarget).stream().noneMatch(e -> !e.isReject())) {
                // 存在无出边的悬空分支（常见于精简测试图未画完整路径），放弃直通推断以防误放行。
                return false;
            }
        }
        return reachable == 1;
    }

    /** 方法说明：沿非驳回边执行 BFS，判断从分支起点是否可到达目标 Join（避免穿过原 fork 节点回环）。 */
    private boolean canReachNode(CompiledDefinition definition, String startKey, String targetKey, String stopNodeKey) {
        if (startKey == null || startKey.isBlank()) {
            return false;
        }
        if (startKey.equals(targetKey)) {
            return true;
        }
        Deque<String> queue = new ArrayDeque<>();
        Set<String> visited = new HashSet<>();
        queue.add(startKey);
        visited.add(startKey);
        while (!queue.isEmpty()) {
            String current = queue.poll();
            for (Edge edge : definition.routeTable().outgoing(current)) {
                if (edge.isReject()) {
                    continue;
                }
                String next = edge.targetNodeKey();
                if (next == null || next.isBlank()) {
                    continue;
                }
                if (next.equals(targetKey)) {
                    return true;
                }
                if (stopNodeKey != null && next.equals(stopNodeKey)) {
                    continue;
                }
                if (visited.add(next)) {
                    queue.add(next);
                }
            }
        }
        return false;
    }

    /** 网关 fork 组运行时元数据快照，用于嵌套 Fork-Join 回挂与内部单分支 Join 拓扑识别。 */
    private record ForkMeta(
            Long outerParentTokenId,
            String forkNodeKey,
            List<String> forkedTargets,
            List<Long> childTokenIds) {
    }

    /**
     * 方法说明：解析 Join 所需的到达数。
     *
     * 规则（动态优先，取代编译期静态入边数）：
     * - 命中网关 fork 组（以到达分支的父 Token ID 反查）→
     *   按该 join 节点的汇聚模式（WAIT_ALL/DROP_TERMINATED，配在 JOIN 节点定义上）求值：
     *   WAIT_ALL 用 expectedCount（严格等满），DROP_TERMINATED 用 expectedCount - droppedCount。
     *   这是关键修复：网关 fork 的分支是条件的，实际派生数运行时才确定，
     *   用编译期静态入边数会让"未命中的分支"永远等不到（包容网关死锁）。
     * - 未命中任何 fork 组（普通节点扇出 / 直连 join）→ 返回 1：直接穿过、不等待。
     */
    private int resolveRequiredJoinCount(ExecutionToken token, KernelSignal signal, NodeExecutionCommand command) {
        ForkGroupInfo forkGroup = forkGroupFor(token);
        if (forkGroup != null) {
            ForkGroupInfo.JoinMode mode = joinMode(signal.targetNodeKey(), command);
            return forkGroup.required(mode);
        }
        // 无网关 fork 组：普通扇出/直连直接穿过（required=1），不参与汇聚等待
        return 1;
    }

    /** 方法说明：读 join 节点的汇聚模式（配在 JOIN 节点定义上），缺失默认 WAIT_ALL。 */
    private ForkGroupInfo.JoinMode joinMode(String joinNodeKey, NodeExecutionCommand command) {
        CompiledDefinition definition = command != null && command.compiledDefinition() != null
                ? command.compiledDefinition() : compiledDefinition;
        if (definition != null && joinNodeKey != null) {
            JoinDependency dep = definition.joinDependencies().get(joinNodeKey);
            if (dep != null && dep.joinMode() != null) {
                return dep.joinMode();
            }
        }
        return ForkGroupInfo.JoinMode.WAIT_ALL;
    }

    /** 方法说明：从到达分支 Token 反查其所属的网关 fork 组集中记录（按父 Token ID）。
     *  普通节点扇出的分支无 fork 组记录，返回 null，join 对它们直接穿过。 */
    private ForkGroupInfo forkGroupFor(ExecutionToken token) {
        Long parentId = token.parentTokenId();
        return parentId == null ? null : forkGroups.get(parentId);
    }

    /**
     * 方法说明：DROP_TERMINATED 剔除——分支 Token 进入"脱离终态"（节点状态 REJECTED/JUMPED/VOIDED，
     * 而非正常 APPROVED 继续沿链到 join）时，从所属 fork 组的需到达数剔除 1，令 join 提前放行。
     *
     * 为什么只看节点状态而非 TokenState：并行语义下分支"放弃汇聚"的标志是它的节点被
     * 驳回/跳转/作废（REJECTED/JUMPED/VOIDED），这些分支不会再沿正常路径到 join；
     * 而 APPROVED（正常完成继续走）的分支仍会到 join，不应剔除。
     * 为什么用 replace CAS 原子更新：同一实例命令串行，但恢复/多线程下仍需原子性；
     * 只有 CAS 成功的那次更新才写入 ChangeSet，避免并发下重复累加 droppedCount。
     */
    private void considerDropTerminated(NodeExecutionCommand command, NodeExecutionResult nodeResult) {
        // ① 取本节点产生的状态变更：无变更（纯路由/等人）直接返回
        ChangeSet changeSet = nodeResult == null ? null : nodeResult.changeSet();
        NodeStatusChange change = changeSet == null ? null : changeSet.getNodeStatusChange();
        if (change == null) {
            return;
        }
        // ② 只认"脱离终态"：REJECTED/JUMPED/VOIDED 意味着该分支永远不会再走到 join；
        //    APPROVED（正常完成继续走）的分支仍会到 join，不能剔除
        NodeStatus status = change.newStatus();
        if (status != NodeStatus.REJECTED && status != NodeStatus.JUMPED && status != NodeStatus.VOIDED) {
            return;
        }
        // ③ 无父 Token = 不是 fork 出来的分支，不参与任何汇聚组
        Long parentId = command.token().parentTokenId();
        if (parentId == null) {
            return;
        }
        // ④ 剔除生效：所属 fork 组的"需到达数"减 1（droppedCount+1），
        //    剩余分支凑满 (expected - dropped) 即可提前放行 join，避免死等已放弃的分支。
        //    配额与节点状态同一 ChangeSet 落库，重启后不会丢失剔除进度。
        ForkGroupInfo current = forkGroups.get(parentId);
        if (current == null) {
            return;
        }
        ForkGroupInfo updated = new ForkGroupInfo(current.expectedCount(), current.droppedCount() + 1);
        if (forkGroups.replace(parentId, current, updated)) {
            changeSet.addForkGroupChange(new ForkGroupChange(
                    command.nodeState().getInstanceId(), parentId,
                    updated.expectedCount(), updated.droppedCount()));
        }
    }

    /**
     * 方法说明：判断调度结果是否需要自动流转到下一节点。
     *
     * 为什么只看"第一个信号"：调度循环一次只跟一条主线（主 Token 的当前节点），
     * 其余信号要么是派生（交给 scheduleFork）、要么无调度语义（等人）；
     * 且只认 MOVE（join 汇聚完成后已被替换为 MOVE）——这是"继续走"的唯一信号类型。
     */
    private boolean shouldAutoFollow(KernelResult result) {
        if (result.signals().isEmpty()) {
            return false;
        }
        KernelSignal primary = result.signals().getFirst();
        return primary.requiresScheduling()
                && primary.type() == KernelSignal.SignalType.MOVE
                && primary.chainDepth() > 0;
    }

    /**
     * 方法说明：为自动流转构造下一节点的执行命令（信封）：
     * 继承上一命令的变量帧 / compiledDefinition / nodeDefinitionProvider，
     * 用 freshInit 建下一节点的初始 NodeState，目标节点 key 来自 MOVE 信号。
     *
     * 为什么继承而非重新查询：自动链上的每个节点都属同一实例、同一定义版本，
     * 复用上一命令的编译制品与变量帧（并叠加本批次改量，见 scheduleBranch），
     * 避免链上每个节点都重复读库/重编译；NodeState 全新是因为每个节点第一次被激活。
     */
    private NodeExecutionCommand buildNextCommand(
            ExecutionToken token,
            KernelSignal signal,
            NodeExecutionCommand previous) {
        String nextNodeKey = signal.targetNodeKey();
        if (nextNodeKey == null || nextNodeKey.isBlank()) {
            return null;
        }
        NodeState nextState = NodeState.freshInit(
                previous.nodeState().getInstanceId(),
                nodeIdFor(token, nextNodeKey),
                nextNodeKey,
                1);
        return new NodeExecutionCommand(
                token,
                nextState,
                List.of(),
                previous.variables(),
                previous.compiledDefinition(),
                previous.nodeDefinitionProvider(),
                previous.overrides());
    }

    /**
     * 方法说明：为同一 Token 的不同节点生成稳定且互不复用的节点聚合 ID。
     *
     * 为什么是 tokenId * 质数 + hash(key)：要满足三个性质——
     * ① 同一 (token, nodeKey) 永远算出同一 ID（幂等恢复、路由回填一致）；
     * ② 不同 (token, nodeKey) 组合互不复用（质数乘法把 token 与 hash 混合，
     *    两个不同组合撞出同一 long 的概率可忽略，避免任务/状态串节点）；
     * ③ 支持绝对值取正（hash 可能为负）。Long.MIN_VALUE 的绝对值会溢出，特判转 MAX。
     */
    private long nodeIdFor(ExecutionToken token, String nodeKey) {
        return NodeIdCodec.nodeIdFor(token.tokenId(), nodeKey);
    }

    /** 方法说明：撤回并行网关分叉后清理内存中的 fork 组配额与元数据，避免残留半汇聚状态。 */
    public void removeForkGroup(long forkTokenId) {
        forkGroups.remove(forkTokenId);
        forkMetaByTokenId.remove(forkTokenId);
    }

    /**
     * 方法说明：按条目更新时间逐 key 清理长期（> 7 天）挂起未完成的半汇聚条目，防止内存泄漏的同时保护正常人工审批中的 Join。
     */
    private void maybeCleanupStaleJoins() {
        long now = System.currentTimeMillis();
        if (now - lastJoinCleanupTime < JOIN_CLEANUP_INTERVAL_MS) {
            return;
        }
        lastJoinCleanupTime = now;
        if (joinArrivalUpdatedAt.isEmpty()) {
            return;
        }
        long expireBefore = now - JOIN_STALE_TIMEOUT_MS;
        int removed = 0;
        for (var entry : joinArrivalUpdatedAt.entrySet()) {
            if (entry.getValue() < expireBefore
                    && joinArrivalUpdatedAt.remove(entry.getKey(), entry.getValue())) {
                joinArrivals.remove(entry.getKey());
                removed++;
            }
        }
        if (removed > 0) {
            log.warn("清理超过7天未收敛的半汇聚条目 count={} 剩余条数={}", removed, joinArrivals.size());
        }
    }
}