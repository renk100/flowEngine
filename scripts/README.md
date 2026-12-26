# 测试与压测脚本

所有脚本默认访问 `http://127.0.0.1:8080`，可用命令行参数（`--base` / `--base-url`）或环境变量
`WORKFLOW_BASE_URL` 覆盖。真实接口脚本需要先启动 Spring Boot 服务（依赖 MySQL/Redis），并确保目标库可写。

## 工具分组

这些脚本只通过 HTTP 调用已启动服务，不主动清空业务表；需要清库的隔离基准在 [`../perf/`](../perf/README.md)。

### 功能与接口验证

| 脚本 | 用途 |
|---|---|
| `run_suite.py` / `test_suite/` | **推荐**：插件化、零第三方依赖、Keep-Alive 连接池、定义缓存、支持 `--workers N` 并发与 `--group`/`--tag`/`--case` 过滤的新一代端到端套件（详见 [`docs/testing/extending-tests.md`](../docs/testing/extending-tests.md)） |
| `api_functional_test.py` | 全接口功能完整性测试（定义、实例、任务、批量、集群、异步、管理面） |
| `functional_cases.py` | 旧版业务用例脚本（保留兼容，`--case uc01`）；新用例请添加到 `scripts/test_suite/cases/` |
| `test_definitions.py` | 旧版脚本公共模块：默认地址解析和动态部署等价测试定义，不单独执行 |

### 压力与稳定性验证

| 脚本 | 用途 |
|---|---|
| `api_pressure_test.py` | 流程启动接口压测；未指定定义时自动部署临时定义 |
| `full_api_stress_test.py` | 全接口压力测试与运行图/子流程断言 |
| `action_query_pressure_test.py` | 转办、驳回、跳审、撤回等动作矩阵及查询接口压测 |
| `unified_pressure_test.py` | 与 [`docs/testing/test-plan.md`](../docs/testing/test-plan.md) 对应的统一压力场景 |
| `sustained_pressure_test.py` | 长时稳态压测（start 或 approve） |
| `async_pressure_test.py` | ASYNC 启动压测及激活意图、首节点续跑验证 |

### 数据库观测

| 脚本 | 用途 |
|---|---|
| `mysql_status_sampler.py` | MariaDB fsync、锁等待、慢查询和网络吞吐采样；应与压测脚本并行运行 |

## 常用示例

```bash
# 插件化测试套件：查看全部用例（离线可用）
python3 scripts/run_suite.py --list

# 插件化测试套件：按组/标签并行运行并导出报告
python3 scripts/run_suite.py --group M --workers 4 --report-md perf/results/suite.md
python3 scripts/run_suite.py --group W --tenant-id legacy --base-url http://127.0.0.1:8080
python3 scripts/run_suite.py --tag recall,composite --base-url http://127.0.0.1:8080
python3 scripts/run_suite.py --tag portal,form,upgrade --tenant-id legacy --base-url http://127.0.0.1:8080

# 全接口功能测试
python3 scripts/api_functional_test.py --base-url http://127.0.0.1:8080

# 业务用例测试（自动部署临时子/父流程定义，不依赖已有业务定义）
python3 scripts/functional_cases.py --case uc11

# 全接口压测（缺省动态部署测试定义）
python3 scripts/full_api_stress_test.py --base http://127.0.0.1:8080

# 动作 + 查询压测
python3 scripts/action_query_pressure_test.py --requests 200 --concurrency 32

# 统一压测（默认自动部署；approve-only/add-sign 为时长驱动，缺省 30s）
python3 scripts/unified_pressure_test.py --mode start --requests 500 --concurrency 32
python3 scripts/unified_pressure_test.py --mode approve-only --duration-s 60 --concurrency 32

# 持续稳态压测
python3 scripts/sustained_pressure_test.py --mode approve --duration-s 90 --concurrency 32

# ASYNC 模式压测
python3 scripts/async_pressure_test.py --requests 500 --concurrency 32
```

## 说明

- `functional_cases.py` 与 `full_api_stress_test.py` 会动态部署临时子/父流程定义（`func-child-*` / `func-parent-*`），
  运行时无需预置业务定义 ID；`full_api_stress_test.py` 可通过 `--def-id` 指定已有定义。
- 压测/功能脚本的每次 `instances/start` 均携带唯一 `businessKey` 或 `seq` 变量，
  避免服务端 2 秒请求指纹防抖（`WF-1053`）把不同实例的请求误判为重复提交；`api_pressure_test.py`
  未指定 `--process-def-id` 时同样会自动部署临时定义。
- 退回 START 后流程暂停在 `start` 并为发起人生成待办，仅允许 `resubmit`（重新提交）或 `withdraw`（终止）；
  `uc11` 按此语义验证重提后重新进入 `approve`。
- `mysql_status_sampler.py` 支持 `WORKFLOW_DB_HOST/PORT/USERNAME/PASSWORD/NAME`，用于压测期间并行采样，不修改业务数据
  （`--slow-log` 会临时开启慢查询日志并在结束时恢复）。
- 输出中的延迟均为毫秒；压测报告 JSON 默认写入 `perf/results/`（已 gitignore）。
