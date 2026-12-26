# flowEngine

高吞吐、可恢复的工作流引擎。运行时以 `ExecutionToken + NodeState + ChangeSet` 驱动，使用分片串行执行、WAL 确认和批量落库保证同实例顺序与故障恢复。

## 快速开始

依赖：JDK 21、Maven 3.9+、MariaDB 10.11（或 MySQL 8）、Redis 7（可选）。

```bash
docker compose up -d
mvn spring-boot:run
```

启动后访问：
- 管理控制台：`http://localhost:8080/index.html`（默认根路径 `/`）
- 用户端个人工作台：`http://localhost:8080/portal.html`（待办 / 已办 / 我发起的 / 已读未读 / 发起申请，抄送一期预留）

## 内置能力与控制台

- 总览、流程管理与可视化设计器（支持 `variableMode: USED_ONLY`、表单绑定、摘要标题模板、节点字段权限矩阵）；
- **表单建模与分级存储**：不可变版本化表单（含子表 `<=20` 行、附件 URL/路径元数据 `<=5MB`、服务端重算计算字段、字段级三方合并、`form_data` / `form_data_head` 温层修订）；
- **用户端个人工作台**：按 `X-Operator-Id` 严格隔离，支持待办/已办/我发起的、单跳委托独立已读/未读（`task_read_state` 直写 DB，不进 WAL）；
- **流程定义版本升级**：版本差异对比、Dry-Run 兼容性预检、分片原子重绑定与 5 步变量回填（`definition_upgrade_job` 幂等与租约回收）；
- 实例运行图、任务中心、审计/变量/轨迹查询、转办、三种加签、退回、跳审、撤回、委托规则与运维干预。

控制台与工作台的操作人 ID 以 `X-Operator-Id` 发送、租户以 `X-Tenant-Id` 传递；生产环境必须由可信网关注入并剥离客户端伪造头。

## 文档导航

| 主题 | 文档 |
|---|---|
| 文档总索引 | [docs/README.md](docs/README.md) |
| 当前架构与请求链路 | [docs/architecture/README.md](docs/architecture/README.md) |
| 目标架构演进 | [docs/architecture/target-architecture.md](docs/architecture/target-architecture.md) |
| 部署与生产运维 | [docs/operations/](docs/operations/) |
| 测试与性能验收 | [docs/testing/](docs/testing/) |
| 接口与功能测试脚本 | [scripts/README.md](scripts/README.md) |
| 隔离库性能基准工程 | [perf/README.md](perf/README.md) |

## 常用验证

```bash
# 单元与集成回归（离线 CI 门禁）
mvn -q verify

# 前端 JS 语法检查
for f in src/main/resources/static/js/*.js; do node --check "$f" || exit 1; done

# 已启动服务时：插件化 L3 端到端套件（推荐，自动发现 W/M/R/D/F/G/Q/Z 用例）
python3 scripts/run_suite.py --list
python3 scripts/run_suite.py --group W,M --workers 4 --tenant-id legacy --base-url http://127.0.0.1:8080

# 已启动服务时：全接口功能验证
python3 scripts/api_functional_test.py --base-url http://127.0.0.1:8080

# 稳态压力测试
python3 scripts/sustained_pressure_test.py --mode start --duration-s 60
```

`perf/` 中的基准脚本可清空业务表，只能连接隔离测试库；详见其 README。
