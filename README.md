# flowEngine

高吞吐、可恢复的工作流引擎。运行时以 `ExecutionToken + NodeState + ChangeSet` 驱动，使用分片串行执行、WAL 确认和批量落库保证同实例顺序与故障恢复。

## 快速开始

依赖：JDK 21、Maven 3.9+、MariaDB 10.11（或 MySQL 8）、Redis 7（可选）。

```bash
docker compose up -d
mvn spring-boot:run
```

启动后访问 `http://localhost:8080/`。

## 内置控制台

- 总览、流程管理与可视化设计器；
- 实例运行图、任务中心、审计/变量/轨迹查询；
- 转办、三种加签、退回、跳审、撤回与运维干预。

控制台的操作人 ID 会以 `X-Operator-Id` 发送；生产环境必须由可信网关注入并剥离客户端伪造头。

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
# 单元与集成回归
mvn -q verify

# 已启动服务时：全接口功能验证
python3 scripts/api_functional_test.py --base-url http://127.0.0.1:8080

# 稳态压力测试
python3 scripts/sustained_pressure_test.py --mode start --duration-s 60
```

`perf/` 中的基准脚本可清空业务表，只能连接隔离测试库；详见其 README。
