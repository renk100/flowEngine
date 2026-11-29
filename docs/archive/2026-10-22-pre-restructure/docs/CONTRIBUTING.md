# Contributing

感谢参与 flowEngine。提交前请阅读以下约定。

## 开发环境

- **JDK 21**（项目使用 record/sealed/switch 表达式等现代语法）
- **Maven 3.9+**
- **MariaDB 10.11**（推荐，schema 迁移使用 MariaDB 兼容的幂等 DDL）或 MySQL 8.x（需将迁移中的
  `ADD COLUMN IF NOT EXISTS` / `CREATE INDEX IF NOT EXISTS` 改为等价写法）
- **Redis 7**（可选：单节点可用 `WORKFLOW_ROUTE_INDEX_LOCAL_ONLY=true` 完全跳过）

快速启动：

```bash
docker compose up -d            # 启动 MariaDB + Redis
mvn spring-boot:run             # Flyway 自动建表/迁移；控制台 http://localhost:8080
```

如使用自有数据库/Redis：在项目根目录创建 `application-local.yml`（已 gitignore）覆盖连接配置，
或使用 `WORKFLOW_DB_HOST`/`WORKFLOW_DB_PASSWORD` 等环境变量（优先级更高）。

## 构建与测试

```bash
mvn -q verify                   # 编译 + 全量测试（CI 使用同一命令）
mvn test -Dtest=SomeTest        # 单测
```

- 81 个环境门控用例（真实 DB/WAL/端到端）默认跳过；需要时通过环境变量显式启用
  （见 `src/test/java/com/workflow/acceptance/`）。
- 改动核心路径（内核/提交器/落库链路）时，请同时运行：
  - `python3 scripts/api_functional_test.py`（42 项全接口功能验证）
  - `python3 scripts/sustained_pressure_test.py --mode start --duration-s 60`（稳态压测）

## 代码约定

- **注释**：关键方法必须写明"为什么"（设计动机/权衡/历史缺陷），而不只是"做什么"；
  复杂分支在方法体内按步骤编号注释。
- **不可变优先**：内核状态（ExecutionRuntime/CompiledDefinition 等）使用 record 快照，
  变更通过 `withXxx` 派生新对象。
- **提交粒度**：一个提交解决一件事；核心行为变更附测试。
- **错误语义**：可重试（WF-3501 等）与不可重试（WF-3101/3202/3203/3102 等）必须严格区分，
  禁止把路由/业务冲突伪装成"系统繁忙"。
- **性能**：大表查询必须走索引且可用 `EXPLAIN` 验证；新增后台通道必须定义
  "领取租约 + 崩溃回收"（参考 `scheduled_job`/`event_outbox` 的 claimed_at 模式）。

## 架构入口

| 主题 | 文档 |
|---|---|
| 总览与配置 | `README.md` |
| 多节点部署 | `docs/multi-node-deployment.md` |
| 架构演进 | `docs/architecture-next-generation.md` |
| 生产运维 | `docs/production-runbook.md` |
| 测试计划 | `docs/test-plan.md` |

## 提交 PR

1. Fork 并新建分支（`feat/xxx`、`fix/xxx`）；
2. 保证 `mvn -q verify` 通过；
3. PR 描述包含：问题背景、方案、行为差异（如有）、测试证据（命令与输出摘要）。
