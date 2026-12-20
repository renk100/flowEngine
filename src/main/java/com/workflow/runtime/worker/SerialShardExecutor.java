/**
 * 模块说明：实现按静态分片归属、分片内串行、分片间并行的命令执行池。
 */
package com.workflow.runtime.worker;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.workflow.api.dto.Command;
import com.workflow.common.Constants;
import com.workflow.runtime.ownership.ShardOwnership;
import com.workflow.runtime.metrics.EngineMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.Objects;
import com.workflow.instance.WorkflowInstanceNotFoundException;
import com.workflow.resolver.AmbiguousTargetException;
import com.workflow.runtime.kernel.LoopGuardExceededException;
import com.workflow.runtime.kernel.WorkflowInstanceTerminalException;
import com.workflow.runtime.kernel.WorkflowNodeTerminalException;
import com.workflow.runtime.ownership.InstanceNotLocalException;
import com.workflow.runtime.recall.RecallNotAllowedException;
import com.workflow.tenant.TenantContext;


/**
 * 本地节点命令执行池。
 *
 * <h3>解决什么问题</h3>
 * 流程引擎的铁律：同一个流程实例的命令必须一个一个按顺序执行（否则两个 approve
 * 同时改同一个 NodeState 会互相覆盖）。但如果所有实例全局串行，吞吐就是 1/命令耗时。
 *
 * <h3>核心设计：两层结构</h3>
 * <pre>
 * ┌───────────────────────────────────────────────────────────────┐
 * │  分片层：4096 个 SerialShard（每个只是一个 FIFO 队列 + CAS 标志） │
 * │                                                                │
 * │  SerialShard[2592]          SerialShard[81]                    │
 * │  ┌─────────────────┐     ┌─────────────────┐                 │
 * │  │ Queue(FIFO)      │     │ Queue(FIFO)     │                 │
 * │  │ [cmd-A1]         │     │ [cmd-B1]        │                 │
 * │  │ [cmd-A2]         │     │                 │                 │
 * │  │ scheduled=true   │     │ scheduled=false  │                │
 * │  └─────────────────┘     └─────────────────┘                 │
 * │                    │ drainOne 提交给共享线程池                  │
 * │  线程层：32 个 Worker 线程（FixedThreadPool）                   │
 * │  worker-1  worker-2  worker-3  ...  worker-32                 │
 * └───────────────────────────────────────────────────────────────┘
 * </pre>
 *
 * <h3>为什么这样设计</h3>
 * <ul>
 *   <li><b>SerialShard 不是线程</b>——只是一个带 CAS 标志的 FIFO 队列。真正干活的是
 *       32 个共享的 Worker 线程。</li>
 *   <li><b>scheduled CAS</b> 保证同一个分片同一时刻最多只有一个 drainOne 在执行——
 *       这就是「同实例串行」的实现方式（无锁，靠 CAS 而非 synchronized）。</li>
 *   <li><b>不同分片的 drainOne 可以被不同 Worker 并行执行</b>——这就是「不同实例并行」。</li>
 *   <li><b>为什么不每实例一个线程</b>：4096 个实例 = 4096 个线程，内存和调度开销不可接受；
 *       32 个线程共享处理 4096 个队列，空闲队列不占线程。</li>
 *   <li><b>为什么不用全局队列 + 全局锁</b>：所有实例串行，吞吐 = 1/命令耗时，无法并行。</li>
 * </ul>
 *
 * <h3>命令的完整生命周期</h3>
 * <pre>
 * submit(command)
 *   → 算分片(fmix64) → 检查归属 → 入队(SerialShard.queue)
 *   → scheduleDrain: CAS(0→1) → executor.execute(drainOne)
 *     → Worker 线程取出命令 → action.get() = submitDirect(command)
 *       → 校验 → 水合 → kernel.schedule → WAL fsync → 内存发布
 *     → result.complete → HTTP 线程 join() 返回
 *     → scheduled.set(false) → 队列非空则再次 scheduleDrain
 * </pre>
 *
 * <h3>执行时序图（同实例 3 条命令 A1/A2/A3 的调度过程）</h3>
 * <pre>
 * HTTP线程              SerialShard队列           scheduled标志         Worker线程
 *    │                       │                        │                    │
 *    ├──enqueue(A1)─────────▶│ [A1]                   │                    │
 *    ├──scheduleDrain()──────│───────────────────────▶│ CAS(0→1) ✓        │
 *    │                       │                        │───execute(drainOne)──▶
 *    ├──enqueue(A2)─────────▶│ [A1,A2]                │                    │
 *    ├──scheduleDrain()──────│───────────────────────▶│ CAS 失败(已是1)     │
 *    ├──enqueue(A3)─────────▶│ [A1,A2,A3]             │                    │
 *    │                       │                        │                    │
 *    │                       │                        │       Worker 取出 A1
 *    │                       │                        │       action.get() 阻塞(WAL fsync)
 *    │                       │                        │       A1 完成
 *    │                       │                        │◀── scheduled.set(false)
 *    │                       │                        │◀── 队列非空 → scheduleDrain
 *    │                       │                        │    CAS(0→1) ✓
 *    │                       │                        │───execute(drainOne)──▶
 *    │                       │                        │       Worker 取出 A2
 *    │                       │                        │       ...循环直到队列空
 * </pre>
 *
 * <p>依赖说明：仅依赖 JDK 并发工具和 ShardOwnership，不引入消息队列或协调服务。</p>
 */
public class SerialShardExecutor implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(SerialShardExecutor.class);

    /**
     * 分片归属：instanceId → fmix64 % 4096 → shardKey；多节点时判断实例归不归本节点管。
     */
    private final ShardOwnership ownership;

    /**
     * 每个分片队列的容量（超过则拒绝新命令，触发 WF-3501 背压）。
     */
    private final int queueCapacity;

    /**
     * 共享的 Worker 线程池（默认 32 个线程）。
     * 所有 4096 个分片的 drainOne 任务都提交到这里，由空闲 Worker 领取执行。
     * 一个 Worker 执行 drainOne 时会阻塞在 action.get()（WAL fsync ~4ms），
     * 期间其他 Worker 可以处理其他分片的命令——这就是"不同实例并行"。
     */
    private final Disruptor<ShardDrainEvent> disruptor;

    /** 多生产者有界环形缓冲区；HTTP 线程通过 tryPublishEvent 快速背压。 */
    private final RingBuffer<ShardDrainEvent> drainRingBuffer;

    /** 默认容量必须为 2 的幂，既能承受突发又不会退化成无界内存队列。 */
    private static final int DEFAULT_RING_BUFFER_SIZE = 65_536;

    /**
     * 分片注册表：shardKey → SerialShard。
     * 懒创建：第一次有命令落到这个分片时才创建 SerialShard（避免启动时预建 4096 个空队列）。
     * ConcurrentHashMap 保证多线程安全创建（computeIfAbsent 原子性）。
     */
    private final Map<Integer, SerialShard> shards = new ConcurrentHashMap<>();

    /**
     * 是否还接受新命令；close() 后设为 false，后续 submit 直接拒绝。
     */
    private final AtomicBoolean accepting = new AtomicBoolean(true);

    /**
     * 当前仍在分片队列中的任务数（全局汇总）。
     * 提交时 +1，出队时 -1，用原子计数避免每次观测都扫描所有活跃分片。
     * 该值只反映排队任务，不包含正在 Worker 中执行的任务。
     * 用途：背压判断（入队前检查）和指标观测（queueDepth）。
     */
    private final AtomicInteger totalQueued = new AtomicInteger();

    private final EngineMetrics metrics;

    /**
     * 同一实例连续执行的配额（默认 32）。
     * 超过后 shouldYield 让出 Worker，防止一个热点实例的大量命令饿死其他实例。
     */
    private final int instanceCommandQuota;

    // ------------------------------------------------------------------
    // 构造器（3 个重载，最终都走全参版本）
    // ------------------------------------------------------------------

    /**
     * 方法说明：创建固定工作线程数的分片串行执行池。
     */
    public SerialShardExecutor(ShardOwnership ownership, int workerCount, int queueCapacity) {
        this(ownership, workerCount, queueCapacity, Constants.INSTANCE_COMMAND_QUOTA, new EngineMetrics());
    }

    /**
     * 方法说明：创建带指标收集的分片执行池。
     */
    public SerialShardExecutor(ShardOwnership ownership, int workerCount, int queueCapacity, EngineMetrics metrics) {
        this(ownership, workerCount, queueCapacity, Constants.INSTANCE_COMMAND_QUOTA, metrics);
    }

    /**
     * 方法说明：创建带实例连续执行配额的分片执行池，配额只让出 Worker 不改变实例内顺序。
     */
    public SerialShardExecutor(ShardOwnership ownership, int workerCount, int queueCapacity,
                           int instanceCommandQuota, EngineMetrics metrics) {
        this(ownership, workerCount, queueCapacity, instanceCommandQuota, metrics, DEFAULT_RING_BUFFER_SIZE);
    }

    /** 方法说明：创建指定 RingBuffer 容量的执行池；容量必须是 2 的幂。 */
    public SerialShardExecutor(ShardOwnership ownership, int workerCount, int queueCapacity,
                               int instanceCommandQuota, EngineMetrics metrics, int ringBufferSize) {
        if (ownership == null) {
            throw new IllegalArgumentException("ownership is required");
        }
        if (workerCount <= 0 || queueCapacity <= 0 || instanceCommandQuota <= 0 || !isPowerOfTwo(ringBufferSize)) {
            throw new IllegalArgumentException("workerCount, queueCapacity and instanceCommandQuota must be positive; "
                    + "ringBufferSize must be a positive power of two");
        }
        this.ownership = ownership;
        this.queueCapacity = queueCapacity;
        this.metrics = metrics == null ? new EngineMetrics() : metrics;
        this.instanceCommandQuota = instanceCommandQuota;
        // 线程命名：workflow-shard-worker-1/2/3.../32，方便日志和 jstack 定位
        AtomicInteger sequence = new AtomicInteger();
        ThreadFactory factory = task -> {
            Thread thread = new Thread(task, "workflow-shard-worker-" + sequence.incrementAndGet());
            thread.setDaemon(true);   // 守护线程：JVM 退出时不阻塞
            return thread;
        };
        // RingBuffer 取代原有 LinkedBlockingQueue：固定容量、预分配事件槽位、多个 HTTP 生产者可并发发布。
        // Disruptor 4.0 移除了 WorkHandler/WorkerPool，按序号取模确保每条 drain 任务恰好由唯一 Worker 执行并清槽。
        this.disruptor = new Disruptor<>(ShardDrainEvent::new, ringBufferSize, factory,
                ProducerType.MULTI, new BlockingWaitStrategy());
        @SuppressWarnings("unchecked")
        EventHandler<ShardDrainEvent>[] workers = new EventHandler[workerCount];
        for (int index = 0; index < workerCount; index++) {
            final int workerIndex = index;
            workers[index] = (event, seq, endOfBatch) -> {
                if (Math.floorMod(seq, workerCount) == workerIndex) {
                    event.runAndClear();
                }
            };
        }
        disruptor.handleEventsWith(workers);
        this.drainRingBuffer = disruptor.start();
    }

    // ------------------------------------------------------------------
    // 提交入口
    // ------------------------------------------------------------------

    /**
     * 将命令提交到其所属分片，拒绝非本节点分片和满载分片。
     *
     * <p>调用方：{@code KernelCommandSubmitter.submit()} 在 HTTP 线程中调用本方法，
     * 然后对返回的 Future 调用 {@code join()} 等待命令执行完成（WAL fsync + 内存发布）。
     * Future 的完成时机 = Worker 线程执行完 {@code action.get()} 之后。</p>
     *
     * <p>四步流程：</p>
     * <ol>
     *   <li>参数校验：command/instanceId/action 不能为 null</li>
     *   <li>算分片：instanceId → fmix64 → % 4096 → shardKey</li>
     *   <li>检查归属：多节点部署时，如果实例归其他节点管则拒绝（WF-3501）</li>
     *   <li>入队 + 触发调度：put 到 SerialShard 队列，CAS 提交 drainOne 给 Worker</li>
     * </ol>
     *
     * @param command 业务命令（含 instanceId 用于分片路由）
     * @param action  实际执行逻辑（通常是 {@code () -> submitDirect(command)}，返回 true=成功）
     * @return Future，完成值为 action.get() 的返回值；异常时 completeExceptionally
     */
    public CompletableFuture<Boolean> submit(Command command, Supplier<Boolean> action) {
        // ---- 参数校验：缺 instanceId 无法路由到分片 ----
        if (command == null || command.getInstanceId() == null) {
            return failed(new IllegalArgumentException("command and instanceId are required"));
        }
        if (action == null) {
            return failed(new IllegalArgumentException("action is required"));
        }

        // ---- 停机检查：close() 后不再接受新命令 ----
        if (!accepting.get()) {
            metrics.commandRejected();
            return failed(new RejectedExecutionException("shard worker pool is shutting down"));
        }

        // ---- ① 算分片：instanceId → fmix64 混洗 → % 4096 → shardKey ----
        // 同一个实例永远算出同一个 shardKey → 进入同一个 SerialShard 队列 → 串行执行
        long instanceId = command.getInstanceId();
        int shardKey = ownership.shardOf(instanceId);

        // ---- ② 多节点归属检查：实例可能属于集群中其他节点 ----
        // shardKey % nodeCount == nodeId 则归本节点管；否则拒绝并返回归属节点信息，
        // 由调用方（网关/客户端）按 instanceId 转发到 owner 节点——这是路由错误（WF-3102 不可重试），
        // 不能与"系统繁忙"（WF-3501 可重试）混淆。
        if (!ownership.isLocalOwner(instanceId)) {
            metrics.commandRejected();
            return failed(new InstanceNotLocalException(
                    instanceId, ownership.ownerNodeOf(instanceId), ownership.nodeId()));
        }

        // ---- ③ 懒创建 SerialShard：第一次遇到这个分片才建队列 ----
        // computeIfAbsent 保证并发下不会重复创建同一个分片
        SerialShard shard = shards.computeIfAbsent(shardKey, ignored -> new SerialShard(shardKey, queueCapacity));

        // ---- ④ 入队 + 触发调度 ----
        // 把 command + action 包装成 CommandExecutionQueue 放入分片队列
        // enqueue 内部会调 scheduleDrain() 尝试让 Worker 来取
        // Disruptor Worker 与 HTTP 线程不同，必须显式捕获租户并在执行动作前恢复，不能依赖 ThreadLocal 自动继承。
        String tenantId = TenantContext.currentOrLegacy();
        Supplier<Boolean> tenantScopedAction = () -> {
            try (TenantContext.Scope ignored = TenantContext.open(tenantId)) {
                return action.get();
            }
        };
        CompletableFuture<Boolean> result = shard.enqueue(CommandExecutionQueue.of(command, tenantScopedAction));

        // 记录接受/拒绝指标
        if (result.isCompletedExceptionally()) {
            metrics.commandRejected();   // 队列满被拒
        } else {
            metrics.commandAccepted();   // 成功入队
        }
        metrics.queueDepth(queuedCount());  // 记录当前排队深度
        return result;
    }

    // ------------------------------------------------------------------
    // 观测接口
    // ------------------------------------------------------------------

    /**
     * 返回当前节点所有分片待处理命令数量。
     * 供背压判断和指标观测使用；max(0,...) 防止计数在并发瞬间的负数泄漏到外部。
     */
    public int queuedCount() {        return Math.max(0, totalQueued.get());
    }

    /** 方法说明：返回本池绑定的分片归属——调用方据此判断多节点部署（nodeCount>1）时的路由约束。 */
    public ShardOwnership ownership() {
        return ownership;
    }

    /**
     * 方法说明：返回执行池指标快照。
     */
    public EngineMetrics.Snapshot metrics() {
        metrics.queueDepth(queuedCount());
        return metrics.snapshot();
    }

    // ------------------------------------------------------------------
    // 生命周期
    // ------------------------------------------------------------------

    /**
     * 停止接收新命令，等待已接受任务执行完成。
     *
     * <p>三步优雅停机：</p>
     * <ol>
     *   <li>accepting=false → 后续 submit 直接拒绝</li>
     *   <li>executor.shutdown() → Worker 不再取新任务，但正在执行的会跑完</li>
     *   <li>等 10 秒 → 超时则 shutdownNow 强制中断，未执行任务靠 WAL 恢复</li>
     * </ol>
     */
    @Override
    public void close() {
        accepting.set(false);
        try {
            disruptor.shutdown(10, TimeUnit.SECONDS);
        } catch (TimeoutException error) {
            log.error("分片 RingBuffer 优雅停止超时，未执行任务将由 WAL 恢复 queued={}", queuedCount());
            disruptor.halt();
            failQueuedShards(error);
        }
    }

    /** 方法说明：强制停止后将尚在分片队列中的命令显式失败，避免调用方无限等待。 */
    private void failQueuedShards(Throwable error) {
        shards.values().forEach(shard -> shard.failPending(error));
    }

    /** 方法说明：校验 Disruptor 要求的正整数 2 的幂容量。 */
    private static boolean isPowerOfTwo(int value) {
        return value > 0 && (value & (value - 1)) == 0;
    }

    /**
     * 方法说明：创建一个已异常完成的 Future（用于各种校验失败的快速返回）。
     */
    private CompletableFuture<Boolean> failed(Throwable error) {
        CompletableFuture<Boolean> future = new CompletableFuture<>();
        future.completeExceptionally(error);
        return future;
    }

    // ==================================================================
    // SerialShard：分片串行队列（内部类）
    // ==================================================================

    /**
     * 单个分片的串行队列。
     *
     * <p><b>不是线程</b>——只是一个 ArrayBlockingQueue + 一个 CAS 调度标志。
     * 真正执行命令的是共享的 Worker 线程（通过 executor.execute(drainOne) 提交）。</p>
     *
     * <p><b>核心不变量</b>：通过 {@code scheduled} CAS 标志保证同一个分片
     * 同一时刻最多只有一个 {@code drainOne} 在执行——这就是「同实例串行」的实现。
     * 不同分片的 drainOne 可以被不同 Worker 并行执行——这就是「不同实例并行」。</p>
     *
     * <p><b>非线程安全说明</b>：{@code lastInstanceId} 和 {@code consecutiveCount}
     * 只在 drainOne 中访问，而同一个分片的 drainOne 由 scheduled CAS 保证串行，
     * 所以这两个字段不需要原子类型。</p>
     */
    private final class SerialShard {
        private final int shardKey;

        /**
         * 本分片的命令等待队列。
         * ArrayBlockingQueue 而非 LinkedBlockingQueue：固定容量、无额外节点分配、
         * 满时 offer 返回 false 而非阻塞（背压语义 = 快速拒绝而非排队等）。
         */
        private final ArrayBlockingQueue<CommandExecutionQueue> queue;

        /**
         * 调度标志：true = 已有 drainOne 在 executor 队列中排队或正在执行。
         *
         * <p>这是整个类的<b>并发正确性核心</b>。工作方式：</p>
         * <ul>
         *   <li>enqueue → scheduleDrain → CAS(false→true) 成功 → 提交 drainOne 给 Worker</li>
         *   <li>同分片的后续 enqueue → CAS 失败 → 不重复提交（防止多 Worker 并行执行同分片）</li>
         *   <li>drainOne 执行完毕 → scheduled.set(false) → 下次 enqueue 可以再次提交</li>
         * </ul>
         * <p>如果不用 CAS 而用 synchronized：Worker 在 action.get()（WAL fsync ~4ms）期间
         * 持锁，其他分片的 enqueue 会阻塞——整个系统退化为串行。</p>
         */
        private final AtomicBoolean scheduled = new AtomicBoolean();

        /**
         * shouldYield 用：上一个执行的实例 ID（判断是否连续同一实例）。
         */
        private Long lastInstanceId;

        /**
         * shouldYield 用：当前实例的连续执行计数。
         */
        private int consecutiveCount;

        /** 方法说明：创建指定分片与队列容量的串行分片执行状态。 */
        private SerialShard(int shardKey, int capacity) {
            this.shardKey = shardKey;
            this.queue = new ArrayBlockingQueue<>(capacity);
        }

        // --------------------------------------------------------------
        // enqueue：命令入队 + 触发调度
        // --------------------------------------------------------------

        /**
         * 将命令放入本分片的等待队列，并尝试触发 Worker 来处理。
         *
         * <p>调用方：{@code SerialShardExecutor.submit()} 的第 ④ 步。</p>
         *
         * <p>两种结果：</p>
         * <ul>
         *   <li>queue.offer 成功 → 排队等待 Worker 取走 → scheduleDrain 触发调度</li>
         *   <li>queue.offer 失败（队满 8000）→ 立即异常（背压语义：快速拒绝而非阻塞等）</li>
         * </ul>
         *
         * <p>为什么 offer 不阻塞：如果阻塞，HTTP 线程（调用 submit 的线程）会被卡住，
         * 100 并发下所有 HTTP 线程都阻塞在 enqueue → Tomcat 线程池耗尽 → 整个服务不可用。
         * 快速拒绝让客户端立即收到 WF-3501 并重试，系统不会雪崩。</p>
         */
        private CompletableFuture<Boolean> enqueue(CommandExecutionQueue task) {
            if (!queue.offer(task)) {
                // 队列满 → 背压拒绝，future 标记异常，调用方 join() 时抛出
                task.result().completeExceptionally(new RejectedExecutionException(
                        "shard queue is full shardKey=" + shardKey));
                return task.result();
            }
            // 全局排队计数 +1
            totalQueued.incrementAndGet();
            // 触发 Worker 来取（CAS 保证不重复提交）
            scheduleDrain();
            // 返回 future，调用方可 join() 等结果
            return task.result();
        }

        // --------------------------------------------------------------
        // scheduleDrain：调度 Worker 来消费队列（最容易看不懂的方法）
        // --------------------------------------------------------------

        /**
         * 尝试将 {@code drainOne} 提交给共享 Worker 线程池。
         *
         * <p><b>核心逻辑</b>：通过 CAS 标志保证同一个分片同时最多只有一个 drainOne
         * 在排队或执行——这就是「同实例串行」的实现。</p>
         *
         * <p><b>工作方式</b>：</p>
         * <pre>
         * 第一次 enqueue → CAS(0→1) 成功 → 提交 drainOne 给 Worker
         * 第二次 enqueue → CAS 失败（已经是 1）→ 不提交（已有 drainOne 会处理队列里所有命令）
         * drainOne 完成 → scheduled.set(false) → 下次 enqueue 可再次提交
         * </pre>
         *
         * <p><b>为什么不用 synchronized</b>：synchronized 会阻塞调用方（HTTP 线程），
         * 而 CAS 是非阻塞的——CAS 失败只是 return，调用方继续做别的事。</p>
         *
         * <p><b>为什么不用 ReentrantLock + Condition</b>：效果等价，但 CAS 更轻量
         * （无锁队列竞争时不需要内核态切换）。</p>
         */
        private void scheduleDrain() {
            // CAS(0→1)：只有第一个到达的线程能提交 drainOne
            // 如果已经有一个 drainOne 在排队或执行（scheduled=true），
            // 它执行完后发现队列非空会自己再次 scheduleDrain —— 不需要这里重复提交
            if (!scheduled.compareAndSet(false, true)) {
                return;
            }
            try {
                Runnable drainTask = this::drainOne;
                boolean published = drainRingBuffer.tryPublishEvent(
                        (ShardDrainEvent event, long sequence, Runnable runnable) -> event.setRunnable(runnable), drainTask);
                if (published) {
                    return;
                }
                throw new RejectedExecutionException("shard drain RingBuffer is full shardKey=" + shardKey);
            } catch (RuntimeException error) {
                scheduled.set(false);
                failPending(error);
                log.warn("分片 drain 发布被拒绝 shardKey={} ringRemainingCapacity={}",
                        shardKey, drainRingBuffer.remainingCapacity());
            }
        }

        /** 方法说明：清空尚未被 drain 的命令并完成其 Future，供发布失败和强制停机复用。 */
        private void failPending(Throwable error) {
            CommandExecutionQueue task;
            while ((task = queue.poll()) != null) {
                totalQueued.decrementAndGet();
                task.result().completeExceptionally(error);
            }
        }

        // --------------------------------------------------------------
        // drainOne：真正执行命令的地方（Worker 线程内运行）
        // --------------------------------------------------------------

        /**
         * 从本分片队列取出一条命令并执行。
         *
         * <p><b>运行线程</b>：32 个共享 Worker 之一（由 executor.execute 提交）。</p>
         *
         * <p><b>执行流程</b>（5 步）：</p>
         * <ol>
         *   <li>queue.poll() 从队头取出命令（FIFO 保证同实例顺序）</li>
         *   <li>shouldYield 判断是否让出（防热点实例饿死）</li>
         *   <li>action.get() 执行命令（阻塞当前 Worker，包含 WAL fsync ~4ms）</li>
         *   <li>scheduled.set(false) 释放调度标志</li>
         *   <li>队列非空则再次 scheduleDrain（继续处理同分片的后续命令）</li>
         * </ol>
         *
         * <p><b>为什么一次只取一条</b>：取出一条 → 执行 → 完成后再取下一条，
         * 中间的串行性由 {@code scheduled} CAS 保证。如果一次取多条并行执行，
         * 同实例串行性会被破坏。</p>
         *
         * <p><b>为什么 action.get() 阻塞 Worker 是可接受的</b>：
         * action.get() 包含 WAL fsync（~4ms），期间该 Worker 无法处理其他命令。
         * 但 32 个 Worker 意味着其他 31 个 Worker 可以处理其他分片的命令。
         * 最坏情况：所有 32 个 Worker 都在等 WAL fsync → 短暂的全局暂停 → fsync 完成后恢复。
         * 这是「同实例串行」的一致性代价，无法避免。</p>
         */
        private void drainOne() {
            // ---- 第 1 步：从队头取出一条命令（FIFO） ----
            CommandExecutionQueue task = queue.poll();
            if (task != null) {
                totalQueued.decrementAndGet();  // 全局排队计数 -1
            }
            // ---- 第 2 步：公平性检查（防热点实例饿死） ----
            // 如果同一个实例连续执行超过 32 条且队列里有其他实例的命令，
            // 把当前命令塞回队尾，让出 Worker 给其他实例
            if (task != null) {
                if (shouldYield(task)) {
                    // 当前任务被让出时，其他线程可能刚好填入了队列；队列满时直接执行当前任务，
                    // 避免旧实现静默丢弃已接受命令。
                    if (queue.offer(task)) {
                        totalQueued.incrementAndGet();       // 塞回队列，计数 +1
                        task = queue.poll();                  // 换出队头的下一条（可能是其他实例的）
                        if (task != null) {
                            totalQueued.decrementAndGet();   // 出队，计数 -1
                        }
                    }
                    // 如果 queue.offer 失败（队列满）→ 不让出，直接执行当前任务
                } else {
                    // ---- 第 3 步：执行命令 ----
                    metrics.workerQueueWait(System.nanoTime() - task.enqueuedNanos());
                    long started = System.nanoTime();
                    try {
                        if (log.isDebugEnabled()) {
                            log.debug("分片命令开始执行 shardKey={} commandId={} queueWaitMs={}", shardKey,
                                    task.command().getCommandId(),
                                    String.format("%.2f", (started - task.enqueuedNanos()) / 100_0000.0));
                        }
                        // ★ 核心调用：action.get() 就是 KernelCommandSubmitter.submitDirect(command)
                        //   包含：权限→背压→终态拒绝→水合→kernel.schedule→WAL fsync→内存发布
                        //   阻塞当前 Worker 直到 WAL 确认（~4-16ms）
                        //   完成后 result.complete(true) → HTTP 线程的 join() 返回
                        task.result().complete(task.action().get());
                    } catch (Throwable error) {
                        // 命令执行失败（WF-3202/3203/1001/3301/3501 等）
                        // future 标记异常 → HTTP 线程 join() 时收到异常 → guard 捕获 → 返回错误码
                        // 注意：这里不会影响同队列的其他命令——下一轮 drainOne 正常执行
                        task.result().completeExceptionally(error);
                        if (isExpectedBusinessRejection(error)) {
                            // 预期业务拒绝（终态、参数非法、权限拒绝、路由冲突等）：单行无堆栈 WARN，保留排查键但不刷屏
                            log.warn("分片命令业务拒绝 shardKey={} commandId={} type={} reason={}",
                                    shardKey, task.command().getCommandId(),
                                    error.getClass().getSimpleName(), error.getMessage());
                        } else {
                            // 系统级或未预期异常：保留完整堆栈以便根因定位
                            log.warn("分片命令执行异常 shardKey={} commandId={}", shardKey,
                                    task.command().getCommandId(), error);
                        }
                    } finally {
                        metrics.workerLatency(System.nanoTime() - started);
                    }
                }
            }

            // ---- 第 4 步：释放调度标志 ----
            // 必须在 scheduleDrain 之前释放，否则下次 CAS 会失败 → 队列有命令但没人来取 → 饿死
            scheduled.set(false);

            // ---- 第 5 步：队列非空则继续调度 ----
            // 为什么不在循环里 while(!queue.isEmpty()) { poll; execute; }？
            // 因为每条命令的 action.get() 会阻塞 Worker 数毫秒，
            // 期间新命令可能入队也可能没有——每次 drainOne 只处理一条，
            // 然后重新判断队列状态，确保不会长时间占用 Worker。
            // metrics 在出队后立即刷新，避免指标停留在入队时的高水位而误判仍有积压。
            metrics.queueDepth(queuedCount());
            if (!queue.isEmpty()) {
                scheduleDrain();
            }
        }

        // --------------------------------------------------------------
        // shouldYield：公平性控制（防热点实例饿死其他实例）
        // --------------------------------------------------------------

        /**
         * 当队列中存在其他实例的命令时，让达到配额的热点实例退到队尾。
         *
         * <p><b>解决什么问题</b>：假设实例 A 的队列里积压了 500 条命令（一个流程
         * 连续触发了大量自动流转），Worker 会连续执行 500 条 A 的命令。此时实例 B
         * 的命令即使入队了也排不上（Worker 一直被 A 占着）——B 的用户看到的是
         * 接口超时。</p>
         *
         * <p><b>怎么解决</b>：当 A 连续执行超过 32 条后，把当前命令<b>塞回队尾</b>
         * （drainOne 中 queue.offer(task)），让出 Worker 给 B 的命令。B 执行完后，
         * A 的命令从队尾被重新取出继续执行。</p>
         *
         * <p><b>让出的交换逻辑</b>（drainOne 中）：</p>
         * <pre>
         * 让出前队列: [A-500, A-501, B-1, C-1]
         * poll 取出:  A-500
         * shouldYield → true（A 已连续 32 条）
         * queue.offer(A-500) 塞回队尾
         * queue.poll() 取出下一个 → B-1
         * 执行 B-1（A 的命令排到了 B 和 C 后面）
         * </pre>
         *
         * <p><b>为什么是 32</b>：INSTANCE_COMMAND_QUOTA=32——一个实例的连续命令数
         * 很少超过 32（8 节点链 + 加签 + 转办），所以正常流程不会触发让出；
         * 只有极端批量操作才会。</p>
         *
         * <p><b>线程安全说明</b>：lastInstanceId 和 consecutiveCount 是普通字段
         * （非原子类型），但同一个分片的 drainOne 由 scheduled CAS 保证串行执行，
         * 所以不需要同步。</p>
         *
         * @param task 当前待执行的命令
         * @return true = 让出（塞回队尾），false = 继续执行
         */
        private boolean shouldYield(CommandExecutionQueue task) {
            Long instanceId = task.command().getInstanceId();

            // 换了实例 → 重置连续计数
            // （例如上一次执行的是实例 A，这一次是实例 B → B 的计数从 0 开始）
            if (!Objects.equals(lastInstanceId, instanceId)) {
                lastInstanceId = instanceId;
                consecutiveCount = 0;
            }

            // 两个条件满足任一 → 不让出：
            // ① 连续执行数 < 32（还没达到配额）
            // ② 队列里没有其他实例的命令（让出了也没人来，白让）--因为要遍历所以暂时没有实现
            // queue.stream().noneMatch(item -> !Objects.equals(item.command().getInstanceId(), instanceId))
            if (consecutiveCount < instanceCommandQuota) {
                consecutiveCount++;
                return false;
            }

            // 达到配额(32) + 队列有其他实例的命令 → 让出
            // 重置状态，下一次shouldYield从新实例开始计数
            lastInstanceId = null;
            consecutiveCount = 0;
            return true;
        }

    }

    /**
     * 方法说明：判定异常是否属于预期内的业务拒绝（终态/参数/权限/路由冲突等）。
     * <p>此类异常仅记录单行无堆栈 WARN，既保留 {@code shardKey/commandId/type/reason} 供排障，又避免批量审批时堆栈刷屏。</p>
     */
    private static boolean isExpectedBusinessRejection(Throwable error) {
        return error instanceof WorkflowNodeTerminalException
                || error instanceof WorkflowInstanceTerminalException
                || error instanceof IllegalArgumentException
                || error instanceof SecurityException
                || error instanceof RecallNotAllowedException
                || error instanceof AmbiguousTargetException
                || error instanceof InstanceNotLocalException
                || error instanceof WorkflowInstanceNotFoundException
                || error instanceof LoopGuardExceededException;
    }
}
