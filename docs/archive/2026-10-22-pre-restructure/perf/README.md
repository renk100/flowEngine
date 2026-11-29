# flowEngine 性能压测工程

## 概览

对项目全部 22 个 HTTP 端点 + 9 种流程形状做系统性能验证。所有脚本可重复执行、参数可调、结果 JSON 落盘。

## 目录结构

```
perf/
├── wf_perf_lib.py          # 核心库：HTTP 客户端、流程工厂、命令发射器、资源采样、统计
├── run_baseline.py         # 写接口基线（8 端点 × 100 并发 × 1500 任务）
├── run_reads.py            # 读接口基线（9 端点 × 100 并发 × 15s 持续）
├── run_flow_scenarios.py   # 流程形状端到端（8 种形状 × 300-500 实例驱动到完成）
├── make_report.py          # 从 results/*.json 生成 Markdown 报告
├── results/                # JSON 结果 + REPORT.md
└── README.md               # 本文件
```

## 快速开始

```bash
# 1. 启动引擎（独立 WAL 目录 + 干净 DB）
rm -rf /tmp/wal-perf && mkdir -p /tmp/wal-perf
WORKFLOW_LOG_DIR=/tmp/flowengine-perf nohup java -jar target/workflow-engine-0.1.0-SNAPSHOT.jar \
  --server.port=8090 --workflow.wal-directory=/tmp/wal-perf &

# 2. 清库（可通过修改 wf_perf_lib.DB 指向其他数据库）
python3 -c "
import pymysql
c = pymysql.connect(host=os.environ.get('WF_DB_HOST','127.0.0.1'), user='root', password=os.environ.get('WF_DB_PASSWORD','root'),
                    database='flow_engine', connect_timeout=10, autocommit=True)
cur = c.cursor(); cur.execute('SET FOREIGN_KEY_CHECKS=0')
for t in ['audit_log','current_nodes','dead_letter','event_outbox','execution_runtime',
          'form_variable','instance_flag','join_arrival','node_aggregate','node_transition_log',
          'pending_change','process_instance','runtime_snapshot','scheduled_job',
          'task_instance','task_relation','sub_process_relation']:
    cur.execute(f'TRUNCATE {t}')"

# 3. 跑基线
python3 perf/run_baseline.py

# 4. 跑读接口
python3 perf/run_reads.py

# 5. 跑流程形状
python3 perf/run_flow_scenarios.py              # 全部 8 种
python3 perf/run_flow_scenarios.py serial,long8 # 指定场景

# 6. 生成报告
python3 perf/make_report.py
```

## 测试矩阵

| 维度 | 覆盖 |
|---|---|
| 写接口 | start, approve, reject, transfer, add-sign, reject-to-node, jump-to-node, withdraw |
| 读接口 | status, detail, current-nodes, variables, records, tasks, pending-feed, tasks-by-assignee, def-instances |
| 定义 | deploy（顺序/并发） |
| 流程形状 | 单节点串行、8 节点长链、并行+汇聚、排他网关、会签 3 人、或签 3 人、比例签 4 人、子流程 |
| 并发 | 100（基线）/ 可参数化 ramp |
| 一致性 | 每场景结束后对账 DB（实例完成数/任务状态/节点终态/死信/WAL 积压） |
| 资源 | CPU%、内存、线程数、JVM GC、DB 连接数、WAL 目录大小、落库积压 |

## 关键机制

### 命令发射器

```
feeder(可选，持续 start) → pending-feed 内存待办源认领 → work 队列 → 并发 poster
```

- 认领源：内存待办任务源 `/tasks/pending-feed`（零落库延迟）或 DB 轮询（可切换）；
- 去重：`claimed` 集合 + 线程锁（`dedupe_by=task` 每任务一次 / `instance` 每实例一次）；
- 发射：150 并发 keep-alive 连接池。

### 资源采样（ResourceSampler）

后台线程每 5s 采样：CPU%（ps）、JVM GC（jstat -gcutil）、线程数（ps nlwp）、DB 连接数（processlist）、WAL 目录字节、落库积压（pending_change status=0）。结果合并进 JSON。

### 一致性对账

每场景结束后检查：实例完成数 = 期望、死信 = 0、WAL 积压 = 0、任务/节点状态分布正确。不一致时标记 `consistent: false` 并输出详情。

## 已知限制

- **终端型接口的持续驱动**：jump/reject-to-node 等会创建新任务，claim 的任务可能在命令处理时节点已流转（幂等拒绝 WF-3203）——需要驱动脚本区分"节点已终态的正确拒绝"与"真实错误"。当前脚本未区分，因此终端型接口的持续 TPS 偏保守。
- **子流程驱动**：子实例的待办任务由引擎自动创建（非直接 start 的产物），当前脚本的 claim 逻辑需适配子实例的 feed 数据。
- **多轮流转的 claim 竞速**：长链流程的每轮新任务依赖上一轮 approve 完成，claim 速率受 feed 可见性延迟影响；串行场景（单轮）不受影响。
- **环境依赖**：MySQL/Redis 部署位置（示例为远程），网络 RTT 影响绝对数值；同机部署数值会更高。

## 结果解读要点

- **写接口 TPS**：突发定量模式（1500 任务瞬间发射），代表管道无阻塞时的上限；
- **读接口 QPS**：15s 持续 GET，代表查询缓存命中时的稳态吞吐；
- **流程形状端到端**：驱动到全部实例完成，TPS = approve 数 / 实际耗时，受多轮流转的喂料延迟影响；
- **API 成功 ≠ 稳定吞吐**：异步落库积压需通过 `backlog_max` 指标确认已消化；
- **一致性**：`consistent: true` = DB 最终状态与预期完全一致 + 死信 0 + 积压 0。
