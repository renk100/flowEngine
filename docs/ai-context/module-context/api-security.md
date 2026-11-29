# 模块上下文：API 接入、幂等与安全鉴权 (API, Idempotency & Security)

> **知识状态**: `APPROVED`  
> **所属模块**: `com.workflow.api`, `com.workflow.infra.idempotent`, `com.workflow.identity`  
> **适用审查**: REST Controller、DTO 校验、幂等保护、权限控制、异常映射  

---

## 1. API 契约与标准端点

| 端点路径 | HTTP 方法 | 功能说明 | 核心入参重点 |
|---|---|---|---|
| `/instances/start` | `POST` | 启动新流程实例 | `processDefKey`, `version`, `variables`, `businessKey` (可选唯一业务键) |
| `/tasks/{id}/approve` | `POST` | 审批同意通过 | `commandId`, `opinion`, `variables` |
| `/tasks/{id}/reject` | `POST` | 审批驳回 | `commandId`, `opinion` |
| `/tasks/{id}/transfer` | `POST` | 任务转交他人 | `commandId`, `targetAssigneeId` |
| `/instances/{id}/add-sign`| `POST` | 实例加签 | `commandId`, `taskId`, `targetAssigneeId`, `position` (BEFORE/AFTER) |
| `/tasks/{id}/reject-to-node`| `POST` | 退回至历史节点 | `commandId`, `targetNodeDefKey`, `opinion` |
| `/tasks/{id}/jump-to-node` | `POST` | 特权跳审至目标节点 | `commandId`, `targetNodeDefKey`, `opinion` |
| `/instances/{id}/withdraw` | `POST` | 发起人主动撤回实例 | `commandId` |
| `/tasks/{id}/recall` | `POST` | 任务/动作级可逆撤回（取回） | `commandId`, `operatorId`, `reason` |
| `/instances/{id}/status` | `GET` | 查询实例状态及当前节点 | 路径参数 `instanceId` |
| `/tasks/pending-feed` | `GET` | 高吞吐待办任务拉取流 | `assigneeId`, 分页游标 |

> 写命令 DTO 统一实现 `CommandRequest`；操作人通过 `@OperatorId` 注入，命令幂等通过
> `@IdempotentCommand("动作名")` 切面统一包裹，控制器不再逐个解析请求头或手工调用守卫。

---

## 2. 幂等防护机制 (`IdempotencyGuard` / 业务防重 / 短窗口防抖)

针对所有写接口（`POST`/`PUT`/`DELETE`/`PATCH`），系统建立三层互补防重体系：
1. **接入层 2 秒请求指纹防抖 (`RequestDeduplicationFilter`)**:
   - 对 `/api/**` 写请求，基于 `Method + URI + 排序 Query 参数 + 稳定业务/认证 Header + 请求体` 计算 SHA-256 指纹；
   - 自动剔除 `X-Request-Id`、`X-Trace-Id`、`X-B3-*`、`X-Forwarded-*` 等易变链路头；
   - 2 秒窗口内完全相同请求直接返回 HTTP 429 (`WF-1053`, `retryable=true`)，不拦截 `GET`/`HEAD`/`OPTIONS`；若下游返回 `5xx` 瞬时故障或未捕获异常，按持锁唯一令牌 Compare-And-Delete（本地原子计算 + Redis Lua 脚本）释放指纹，防止慢请求误删后续新请求锁。
2. **流程发起业务幂等键 (`businessKey`)**:
   - `/instances/start` 支持客户端传入唯一 `businessKey`（写入 WAL `InstanceStartChange` 与 DB `process_instance.business_key`）；
   - 按「本地 Caffeine 热缓存 -> `PendingChangeStore` 未刷盘 WAL 二级索引（含崩溃重启 `RecoveryOrchestrator` WAL 恢复回填）-> 数据库 `findByBusinessKey`」严格线性化顺序查重，叠加进程内 single-flight（使用 `copy().orTimeout` 隔离单等待者超时）、`IdempotencyStore` 30 秒处理中短锁（Redis 故障按高可用 fail-open 降级）与 `uk_instance_business_key` 唯一索引；同步与异步落库冲突统一抛出 `BusinessKeyConflictException`（`WriteBuffer` 隔离进死信并标记实例墓碑拦截后续所有变更，同时触发 `compensateBusinessKeyConflict` 全链路清除任务路由/待办流/Token/NodeState 并回填 DB 胜出实例），保障同一业务单重复发起安全收敛。
3. **命令级幂等守卫 (`IdempotencyGuard`)**:
   - 审批与操作类接口依赖客户端传入的唯一 `commandId` + 含已鉴权 `operatorId` 的稳定 `payloadHash`；
   - **统一接入**: 写端点标注 `@IdempotentCommand("动作名")`，由 `IdempotentCommandAspect` 统一包裹并沿用 `Objects.hash(action, pathId, operatorId, request)` 摘要，兼容滚动发布期间的历史幂等记录；
   - **完全相同重试**: 直接复用并返回首次成功结果；
   - **载荷冲突**: 同 `commandId` 携带不同载荷或被不同 `operatorId` 复用均拒绝执行 (`WF-1051`)；
   - **失败释放**: 业务异常或 `success=false` 响应释放 PROCESSING，同 `commandId` 可重试；仅成功结果固化；
   - **任务终态防线**: 即便更换新 `commandId`，内核与节点执行器也会拦截非 `PENDING` 任务的重复操作 (`WF-3203`)。

---

## 3. 安全与鉴权约束 (Security & Authorization)

1. **操作人校验 (Assignee Check)**:
   - 审批、转办动作的执行人必须与当前待办任务的 `assigneeId` 严格匹配；
   - 或操作人处于系统超级白名单中（配置项 `workflow.permission.allowed-operator-ids`）；
   - 越权操作必须抛出 `SecurityException`，映射为 HTTP 403 (`WF-3403`)。
2. **实例与动作撤回范围控制**:
   - 只有流程发起人或具有管理员特权的角色允许发起 `WITHDRAW`（实例撤回，保留原语义）；
   - 操作人身份默认严格从可信认证网关头 `X-Operator-Id` 解析（默认 `workflow.security.allow-body-operator-fallback=false`：缺失网关头且请求体自报非 0 `operatorId`，或头与请求体不一致均按 `403 WF-3403` 拒绝）；控制器统一通过 `@OperatorId` 注入解析结果，`OperatorIdentityAdvice` 在请求体反序列化后校验头/体一致性，`OperatorIdArgumentResolver` 负责注入；`RECALL`（任务/动作级撤回）要求源动作台账记录的操作人非空非 0 且与当前操作人严格一致，且下游未被任何动作触碰；
   - `JUMP_TO_NODE`（特权跳审）必须限定为系统管理员专属能力。
3. **敏感信息保护**:
   - 严禁在日志或全局异常响应中打印未脱敏的用户密码、外部认证 Token；
   - 生产环境中对外返回的错误响应一律经由 `WorkflowExceptionHandler`，绝严禁向前端暴露 Java 异常堆栈信息。

---

## 4. 全局异常与错误码规范 (`WorkflowExceptionHandler`)

系统建立统一规范的错误码体系，严格区分客户端业务冲突（不可重试）、客户端重试友好冲突与系统故障：

| 错误码 | HTTP 状态码 | 是否可重试 | 异常类型 | 业务原因与调用方处置 |
|---|---|---|---|---|
| `WF-1001` | 400 Bad Request | 否 | `MethodArgumentNotValidException` | 入参格式错误、必填项缺失，请检查入参后重发 |
| `WF-1051` | 200 / 业务错误 | 否 | `IdempotencyGuard` | `commandId` 被不同请求载荷复用 |
| `WF-1052` | 200 / 业务错误 | **是** | `IdempotencyGuard` | 同 `commandId` 仍在处理中，稍后重试 |
| `WF-1053` | 429 Too Many Req | **是** | `RequestDeduplicationFilter` | 2 秒防抖窗口内完全相同请求重复提交 |
| `WF-1404` | 404 Not Found | 否 | `WorkflowInstanceNotFoundException` | 实例不存在或 ID 错误 |
| `WF-2201` | 422 Unprocessable | 否 | `LoopGuardExceededException` | 流程自环次数超限，防死循环保护触发 |
| `WF-3101` | 409 Conflict | 否 | `AmbiguousTargetException` | 加签或跳转目标不明确，存在多个歧义候选 |
| `WF-3102` | 409 Conflict | 否 (需重定向) | `InstanceNotLocalException` | 实例归属集群其他工作节点，网关应按路由表重定向 |
| `WF-3201` | 409 Conflict | **是** | `ExecutionTokenConflictException` | Token 运行态并发推进冲突，使用相同 `commandId` 重试 |
| `WF-3202` | 409 Conflict | 否 | `WorkflowInstanceTerminalException` | 实例已进入终态，禁止继续执行任何操作 |
| `WF-3203` | 409 Conflict | 否 | `WorkflowNodeTerminalException` | 节点已处于终态或该任务已被处理，禁止重复操作 |
| `WF-3204` | 409 Conflict | 否 | `RecallNotAllowedException` | 任务操作不满足可逆撤回条件（下游已流转/操作人非本人/未开启终态撤回） |
| `WF-3403` | 403 Forbidden | 否 | `SecurityException` | 操作人无权执行当前操作 |
| `WF-3501` | 503 Service Unavail | **是** | `SystemBusyException` / 队列满 | 引擎瞬时队列满或背压保护，使用相同 `commandId` 退避重试 |
| `WF-3502` | 503 Service Unavail | **是** | `RetryableStorageException` | 数据库死锁或瞬时连接中断，事务已回滚，可安全重试 |
