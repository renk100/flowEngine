"""高并发 Keep-Alive HTTP 客户端、自适应退避等待与通用不变量断言。

设计原则：
1. 零第三方依赖（仅 stdlib http.client），任何 Python 3.9+ 环境直接运行。
2. 线程局部长连接复用，安全支持 --workers N 并行压跑；遇到服务端回收长连接时自动重连一次。
3. 每次 start/action 自动生成唯一 businessKey/commandId，规避 WF-1053 请求指纹防抖与并行冲突。
4. 预留 X-Tenant-Id 与 X-Operator-Id 头，无缝兼容多租户与撤回身份校验。
"""

from __future__ import annotations

import http.client
import json
import os
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Optional, Sequence
from urllib.parse import urlencode, urlsplit

DEFAULT_BASE_URL = "http://127.0.0.1:8080"
TASK_PENDING = 0
TASK_APPROVED = 1
TASK_REJECTED = 2
TASK_TRANSFERRED = 3
TASK_VOIDED = 4

_RECONNECT_ERRORS = (
    http.client.RemoteDisconnected,
    http.client.ResponseNotReady,
    http.client.CannotSendRequest,
    BrokenPipeError,
    ConnectionResetError,
    ConnectionAbortedError,
)


def resolve_base_url(explicit: Optional[str] = None) -> str:
    """解析目标服务基地址：显式参数 > WORKFLOW_BASE_URL > 默认 127.0.0.1:8080。"""
    return (explicit or os.environ.get("WORKFLOW_BASE_URL") or DEFAULT_BASE_URL).rstrip("/")


class WorkflowAssertionError(AssertionError):
    """测试断言失败（携带请求上下文以便快速定位）。"""


@dataclass(frozen=True)
class ApiResult:
    """统一 HTTP API 响应封装。"""

    status: int
    data: dict[str, Any]
    latency_ms: float
    raw_text: str = ""

    @property
    def success(self) -> bool:
        return self.status == 200 and self.data.get("success") is not False

    @property
    def payload(self) -> Any:
        return self.data.get("data")

    @property
    def error_code(self) -> Optional[str]:
        return self.data.get("errorCode")

    @property
    def error_message(self) -> str:
        return str(
            self.data.get("errorMessage")
            or self.data.get("message")
            or self.data.get("error")
            or ""
        )


def _default_connection_factory(scheme: str, netloc: str, timeout: float) -> http.client.HTTPConnection:
    if scheme == "https":
        return http.client.HTTPSConnection(netloc, timeout=timeout)
    return http.client.HTTPConnection(netloc, timeout=timeout)


class WorkflowClient:
    """线程安全的 flowEngine REST API 客户端。"""

    def __init__(
        self,
        base_url: Optional[str] = None,
        *,
        operator_id: int = 88,
        tenant_id: Optional[str] = None,
        timeout: float = 30.0,
        connection_factory: Optional[Callable[[str, str, float], http.client.HTTPConnection]] = None,
    ) -> None:
        self.base_url = resolve_base_url(base_url)
        self.operator_id = operator_id
        self.tenant_id = tenant_id
        self.timeout = timeout
        self._parsed = urlsplit(self.base_url)
        self._conn_factory = connection_factory or _default_connection_factory
        self._local = threading.local()
        self._conns: list[http.client.HTTPConnection] = []
        self._conns_lock = threading.Lock()
        self._request_count = 0
        self._stats_lock = threading.Lock()

    @property
    def request_count(self) -> int:
        with self._stats_lock:
            return self._request_count

    def close(self) -> None:
        """关闭所有线程缓存的 Keep-Alive 连接。"""
        with self._conns_lock:
            for conn in self._conns:
                try:
                    conn.close()
                except Exception:
                    pass
            self._conns.clear()
        self._local = threading.local()

    def _get_conn(self) -> http.client.HTTPConnection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._conn_factory(self._parsed.scheme, self._parsed.netloc, self.timeout)
            self._local.conn = conn
            with self._conns_lock:
                self._conns.append(conn)
        return conn

    def _drop_conn(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            self._local.conn = None

    def new_command_id(self, prefix: str = "cmd") -> str:
        return f"{prefix}-{uuid.uuid4().hex[:12]}"

    def new_business_key(self, prefix: str = "bk") -> str:
        return f"{prefix}-{uuid.uuid4().hex[:12]}"

    def request(
        self,
        method: str,
        path: str,
        payload: Optional[dict[str, Any]] = None,
        *,
        query: Optional[dict[str, Any]] = None,
        operator_id: Optional[int] = None,
        tenant_id: Optional[str] = None,
        extra_headers: Optional[dict[str, str]] = None,
    ) -> ApiResult:
        """发送 JSON 请求并复用线程局部长连接；连接被服务端关闭时自动重连重试 1 次。"""
        full_path = self._parsed.path.rstrip("/") + path
        if query:
            filtered = {k: v for k, v in query.items() if v is not None}
            if filtered:
                full_path += "?" + urlencode(filtered)

        body = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "Connection": "keep-alive",
        }
        eff_op = self.operator_id if operator_id is None else operator_id
        if eff_op is not None:
            headers["X-Operator-Id"] = str(eff_op)
        eff_tenant = self.tenant_id if tenant_id is None else tenant_id
        if eff_tenant:
            headers["X-Tenant-Id"] = eff_tenant
        if extra_headers:
            headers.update(extra_headers)

        started = time.perf_counter_ns()
        last_err: Optional[Exception] = None
        for attempt in range(2):
            try:
                conn = self._get_conn()
                conn.request(method, full_path, body=body, headers=headers)
                resp = conn.getresponse()
                raw = resp.read().decode("utf-8", errors="replace")
                parsed_data = json.loads(raw) if raw.strip() else {}
                with self._stats_lock:
                    self._request_count += 1
                latency_ms = (time.perf_counter_ns() - started) / 1_000_000
                return ApiResult(status=resp.status, data=parsed_data, latency_ms=latency_ms, raw_text=raw)
            except _RECONNECT_ERRORS as exc:
                last_err = exc
                self._drop_conn()
                if attempt == 1:
                    break
            except Exception as exc:
                last_err = exc
                self._drop_conn()
                break

        with self._stats_lock:
            self._request_count += 1
        latency_ms = (time.perf_counter_ns() - started) / 1_000_000
        return ApiResult(
            status=599,
            data={"success": False, "errorCode": "CLIENT-ERR", "errorMessage": str(last_err)},
            latency_ms=latency_ms,
        )

    # ==================== 断言与等待原语 ====================

    @staticmethod
    def assert_ok(res: ApiResult, ctx: str = "") -> Any:
        if not res.success:
            raise WorkflowAssertionError(
                f"{ctx or 'API 调用失败'}: status={res.status} errorCode={res.error_code} "
                f"msg={res.error_message} body={res.data}"
            )
        return res.payload

    @staticmethod
    def assert_error_code(
        res: ApiResult,
        expected_code: str,
        *,
        expected_status: Optional[int] = None,
        ctx: str = "",
    ) -> ApiResult:
        if expected_status is not None and res.status != expected_status:
            raise WorkflowAssertionError(
                f"{ctx or '错误状态码不匹配'}: expected status={expected_status}, got {res.status} body={res.data}"
            )
        if res.success or res.error_code != expected_code:
            raise WorkflowAssertionError(
                f"{ctx or '错误码不匹配'}: expected errorCode={expected_code}, "
                f"got success={res.success} code={res.error_code} msg={res.error_message}"
            )
        return res

    @staticmethod
    def await_until(
        fn: Callable[[], Any],
        *,
        timeout: float = 15.0,
        initial_interval: float = 0.03,
        max_interval: float = 0.4,
        factor: float = 1.5,
        desc: str = "条件满足",
    ) -> Any:
        """自适应退避轮询：30ms 起步并按 1.5x 封顶 400ms，兼顾低延迟与低后端压力。"""
        deadline = time.monotonic() + timeout
        interval = initial_interval
        last_val: Any = None
        while True:
            last_val = fn()
            if last_val:
                return last_val
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise WorkflowAssertionError(f"等待超时（{timeout:.1f}s）：{desc}（最后结果={last_val!r}）")
            time.sleep(min(interval, remaining))
            interval = min(interval * factor, max_interval)

    # ==================== 流程定义 API ====================

    def deploy_definition(self, key_name: str, name: str, definition: dict[str, Any]) -> dict[str, Any]:
        res = self.request(
            "POST",
            "/api/v1/definitions/deploy",
            {
                "keyName": key_name,
                "name": name,
                "definitionJson": json.dumps(definition, ensure_ascii=False),
            },
        )
        return self.assert_ok(res, f"部署定义 {key_name}")

    def list_definitions(self) -> list[dict[str, Any]]:
        return self.assert_ok(self.request("GET", "/api/v1/definitions"), "查询定义列表")

    def get_definition(self, def_id: int) -> ApiResult:
        return self.request("GET", f"/api/v1/definitions/{def_id}")

    def delete_definition(self, def_id: int) -> ApiResult:
        return self.request("DELETE", f"/api/v1/definitions/{def_id}")

    # ==================== 实例与查询 API ====================

    def start_instance(
        self,
        process_def_id: int,
        version: int = 1,
        *,
        started_by: Optional[int] = None,
        variables: Optional[dict[str, Any]] = None,
        business_key: Optional[str] = None,
        operator_id: Optional[int] = None,
    ) -> int:
        op = self.operator_id if started_by is None else started_by
        res = self.request(
            "POST",
            "/api/v1/instances/start",
            {
                "processDefId": process_def_id,
                "definitionVersion": version,
                "startedBy": op,
                "variables": variables or {},
                "businessKey": business_key or self.new_business_key("suite"),
            },
            operator_id=operator_id if operator_id is not None else op,
        )
        data = self.assert_ok(res, f"启动实例 defId={process_def_id}")
        return int(data["instanceId"])

    def get_detail(self, instance_id: int) -> dict[str, Any]:
        return self.assert_ok(self.request("GET", f"/api/v1/instances/{instance_id}"), f"实例详情 {instance_id}")

    def get_status(self, instance_id: int) -> str:
        data = self.assert_ok(self.request("GET", f"/api/v1/instances/{instance_id}/status"), f"实例状态 {instance_id}")
        if isinstance(data, dict):
            return str(data.get("status", ""))
        return str(data)

    def get_current_nodes(self, instance_id: int) -> list[dict[str, Any]]:
        return self.assert_ok(
            self.request("GET", f"/api/v1/instances/{instance_id}/current-nodes"),
            f"当前节点 {instance_id}",
        ) or []

    def get_variables(self, instance_id: int) -> dict[str, Any]:
        return self.assert_ok(
            self.request("GET", f"/api/v1/instances/{instance_id}/variables"),
            f"实例变量 {instance_id}",
        ) or {}

    def get_graph_preview(self, instance_id: int) -> dict[str, Any]:
        return self.assert_ok(
            self.request("GET", f"/api/v1/instances/{instance_id}/graph-preview"),
            f"运行图预览 {instance_id}",
        )

    def get_graph_preview_raw(self, instance_id: int) -> ApiResult:
        return self.request("GET", f"/api/v1/instances/{instance_id}/graph-preview")

    def get_sub_processes(self, instance_id: int) -> list[dict[str, Any]]:
        return self.assert_ok(
            self.request("GET", f"/api/v1/instances/{instance_id}/sub-processes"),
            f"子流程列表 {instance_id}",
        ) or []

    def get_audit_logs(self, instance_id: int) -> Any:
        return self.assert_ok(
            self.request("GET", f"/api/v1/instances/{instance_id}/audit-logs"),
            f"审计日志 {instance_id}",
        )

    def get_overview_stats(self) -> dict[str, Any]:
        return self.assert_ok(self.request("GET", "/api/v1/overview/stats"), "总览聚合统计")

    # ==================== 任务查询 API ====================

    def get_task(self, task_id: int) -> dict[str, Any]:
        return self.assert_ok(self.request("GET", f"/api/v1/tasks/{task_id}"), f"查询任务 {task_id}")

    def get_tasks(self, instance_id: int) -> list[dict[str, Any]]:
        return self.assert_ok(
            self.request("GET", f"/api/v1/instances/{instance_id}/tasks"),
            f"实例任务 {instance_id}",
        ) or []

    def get_pending_tasks(self, instance_id: int, node_key: Optional[str] = None) -> list[dict[str, Any]]:
        tasks = [t for t in self.get_tasks(instance_id) if int(t.get("status", -1)) == TASK_PENDING]
        if node_key is not None:
            tasks = [t for t in tasks if t.get("nodeDefKey") == node_key]
        return tasks

    def search_tasks(
        self,
        *,
        task_id: Optional[int] = None,
        assignee_id: Optional[int] = None,
        status: Optional[int] = None,
        include_delegated: Optional[bool] = None,
        limit: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        res = self.request(
            "GET",
            "/api/v1/tasks",
            query={
                "taskId": task_id,
                "assigneeId": assignee_id,
                "status": status,
                "includeDelegated": "true" if include_delegated else None,
                "limit": limit,
            },
        )
        return self.assert_ok(res, "搜索任务") or []

    # ==================== 委托管理 API ====================

    def create_delegation(
        self,
        principal_user_id: int,
        delegate_user_id: int,
        *,
        process_def_id: Optional[int] = None,
        actions: Optional[Sequence[str]] = None,
        principal_can_act: bool = True,
        include_in_flight_tasks: Optional[bool] = None,
        valid_from: Optional[str] = None,
        valid_to: Optional[str] = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "principalUserId": principal_user_id,
            "delegateUserId": delegate_user_id,
            "principalCanAct": principal_can_act,
        }
        if process_def_id is not None:
            body["processDefId"] = process_def_id
        if actions is not None:
            body["actions"] = list(actions)
        if include_in_flight_tasks is not None:
            body["includeInFlightTasks"] = include_in_flight_tasks
        if valid_from is not None:
            body["validFrom"] = valid_from
        if valid_to is not None:
            body["validTo"] = valid_to
        return self.assert_ok(self.request("POST", "/api/v1/delegations", body), "创建委托规则")

    def list_delegations(
        self,
        *,
        principal_user_id: Optional[int] = None,
        delegate_user_id: Optional[int] = None,
        active_only: bool = False,
    ) -> list[dict[str, Any]]:
        res = self.request(
            "GET",
            "/api/v1/delegations",
            query={
                "principalUserId": principal_user_id,
                "delegateUserId": delegate_user_id,
                "activeOnly": "true" if active_only else None,
            },
        )
        return self.assert_ok(res, "查询委托规则") or []

    def disable_delegation(self, rule_id: int) -> dict[str, Any]:
        return self.assert_ok(self.request("POST", f"/api/v1/delegations/{rule_id}/disable", {}), f"停用委托 {rule_id}")

    def list_delegation_records(
        self,
        *,
        delegator_id: Optional[int] = None,
        operator_id: Optional[int] = None,
        delegation_rule_id: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        res = self.request(
            "GET",
            "/api/v1/delegations/records",
            query={
                "delegatorId": delegator_id,
                "operatorId": operator_id,
                "delegationRuleId": delegation_rule_id,
            },
        )
        return self.assert_ok(res, "查询代理操作记录") or []

    def get_action_context(self, task_id: int) -> dict[str, Any]:
        return self.assert_ok(
            self.request("GET", f"/api/v1/tasks/{task_id}/action-context"),
            f"任务动作上下文 {task_id}",
        )

    # ==================== 审批动作 API ====================

    def approve(
        self,
        task_id: int,
        *,
        operator_id: Optional[int] = None,
        opinion: str = "同意",
        variables: Optional[dict[str, Any]] = None,
        designations: Optional[list[dict[str, Any]]] = None,
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"commandId": command_id or self.new_command_id("approve"), "opinion": opinion}
        if variables:
            body["variables"] = variables
        if designations:
            body["designations"] = designations
        res = self.request("POST", f"/api/v1/tasks/{task_id}/approve", body, operator_id=operator_id)
        return self.assert_ok(res, f"审批通过 taskId={task_id}")

    def reject(
        self,
        task_id: int,
        *,
        operator_id: Optional[int] = None,
        opinion: str = "驳回",
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        res = self.request(
            "POST",
            f"/api/v1/tasks/{task_id}/reject",
            {"commandId": command_id or self.new_command_id("reject"), "opinion": opinion},
            operator_id=operator_id,
        )
        return self.assert_ok(res, f"驳回 taskId={task_id}")

    def resubmit(
        self,
        task_id: int,
        *,
        operator_id: Optional[int] = None,
        opinion: str = "修改后重提",
        variables: Optional[dict[str, Any]] = None,
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"commandId": command_id or self.new_command_id("resubmit"), "opinion": opinion}
        if variables:
            body["variables"] = variables
        res = self.request("POST", f"/api/v1/tasks/{task_id}/resubmit", body, operator_id=operator_id)
        return self.assert_ok(res, f"重新提交 taskId={task_id}")

    def transfer(
        self,
        task_id: int,
        target_assignee_id: int,
        *,
        operator_id: Optional[int] = None,
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        res = self.request(
            "POST",
            f"/api/v1/tasks/{task_id}/transfer",
            {"commandId": command_id or self.new_command_id("transfer"), "targetAssigneeId": target_assignee_id},
            operator_id=operator_id,
        )
        return self.assert_ok(res, f"转办 taskId={task_id}")

    def add_sign(
        self,
        instance_id: int,
        task_id: int,
        target_assignee_id: int,
        *,
        position: str = "AFTER",
        strategy: str = "PARALLEL",
        reject_policy: Optional[str] = None,
        operator_id: Optional[int] = None,
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "commandId": command_id or self.new_command_id("addsign"),
            "taskId": task_id,
            "targetAssigneeId": target_assignee_id,
            "position": position,
            "strategy": strategy,
        }
        if reject_policy is not None:
            body["rejectPolicy"] = reject_policy
        res = self.request(
            "POST",
            f"/api/v1/instances/{instance_id}/add-sign",
            body,
            operator_id=operator_id,
        )
        return self.assert_ok(res, f"加签 instanceId={instance_id} taskId={task_id}")

    def reject_to_node(
        self,
        task_id: int,
        target_node_def_key: str,
        *,
        return_mode: Optional[str] = None,
        opinion: str = "退回",
        operator_id: Optional[int] = None,
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "commandId": command_id or self.new_command_id("ret"),
            "targetNodeDefKey": target_node_def_key,
            "opinion": opinion,
        }
        if return_mode:
            body["returnMode"] = return_mode
        res = self.request("POST", f"/api/v1/tasks/{task_id}/reject-to-node", body, operator_id=operator_id)
        return self.assert_ok(res, f"退回 taskId={task_id} -> {target_node_def_key}")

    def jump_to_node(
        self,
        task_id: int,
        target_node_def_key: str,
        *,
        opinion: str = "跳审",
        operator_id: Optional[int] = None,
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        res = self.request(
            "POST",
            f"/api/v1/tasks/{task_id}/jump-to-node",
            {
                "commandId": command_id or self.new_command_id("jump"),
                "targetNodeDefKey": target_node_def_key,
                "opinion": opinion,
            },
            operator_id=operator_id,
        )
        return self.assert_ok(res, f"跳审 taskId={task_id} -> {target_node_def_key}")

    def recall_raw(
        self,
        task_id: int,
        *,
        operator_id: int,
        reason: str = "撤回重审",
        command_id: Optional[str] = None,
    ) -> ApiResult:
        """调用任务级可逆撤回（RecallRequest 字段为 reason，且必须传非 0 X-Operator-Id）。"""
        return self.request(
            "POST",
            f"/api/v1/tasks/{task_id}/recall",
            {"commandId": command_id or self.new_command_id("recall"), "reason": reason},
            operator_id=operator_id,
        )

    def recall(
        self,
        task_id: int,
        *,
        operator_id: int,
        reason: str = "撤回重审",
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        return self.assert_ok(
            self.recall_raw(task_id, operator_id=operator_id, reason=reason, command_id=command_id),
            f"撤回 taskId={task_id}",
        )

    def withdraw(
        self,
        instance_id: int,
        *,
        operator_id: Optional[int] = None,
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        res = self.request(
            "POST",
            f"/api/v1/instances/{instance_id}/withdraw",
            {"commandId": command_id or self.new_command_id("withdraw")},
            operator_id=operator_id,
        )
        return self.assert_ok(res, f"终止实例 instanceId={instance_id}")

    def batch_approve(
        self,
        task_ids: Sequence[int],
        *,
        operator_id: Optional[int] = None,
        opinion: str = "批量同意",
        variables: Optional[dict[str, Any]] = None,
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "commandId": command_id or self.new_command_id("batch-approve"),
            "taskIds": list(task_ids),
            "opinion": opinion,
        }
        if variables:
            body["variables"] = variables
        res = self.request("POST", "/api/v1/tasks/batch-approve", body, operator_id=operator_id)
        return self.assert_ok(res, "批量审批通过")

    def batch_reject(
        self,
        task_ids: Sequence[int],
        *,
        operator_id: Optional[int] = None,
        opinion: str = "批量驳回",
        command_id: Optional[str] = None,
    ) -> dict[str, Any]:
        res = self.request(
            "POST",
            "/api/v1/tasks/batch-reject",
            {
                "commandId": command_id or self.new_command_id("batch-reject"),
                "taskIds": list(task_ids),
                "opinion": opinion,
            },
            operator_id=operator_id,
        )
        return self.assert_ok(res, "批量审批驳回")

    # ==================== 高阶等待与不变量校验 ====================

    def await_status(self, instance_id: int, expected: str, *, timeout: float = 15.0) -> str:
        def _check() -> Any:
            st = self.get_status(instance_id)
            return st if st == expected else None

        return self.await_until(_check, timeout=timeout, desc=f"实例 {instance_id} 状态变为 {expected}")

    def await_pending_tasks(
        self,
        instance_id: int,
        *,
        node_key: Optional[str] = None,
        min_count: int = 1,
        timeout: float = 15.0,
    ) -> list[dict[str, Any]]:
        def _check() -> Any:
            tasks = self.get_pending_tasks(instance_id, node_key=node_key)
            return tasks if len(tasks) >= min_count else None

        label = f"实例 {instance_id} 节点 {node_key or '*'} 待办 ≥ {min_count}"
        return self.await_until(_check, timeout=timeout, desc=label)

    def await_sub_processes(
        self,
        instance_id: int,
        *,
        min_count: int = 1,
        timeout: float = 15.0,
    ) -> list[dict[str, Any]]:
        def _check() -> Any:
            subs = self.get_sub_processes(instance_id)
            return subs if len(subs) >= min_count else None

        return self.await_until(_check, timeout=timeout, desc=f"实例 {instance_id} 子流程 ≥ {min_count}")

    def assert_terminal_clean(self, instance_id: int, *, expected_status: str = "COMPLETED") -> None:
        """校验终态实例不残留待办任务。"""
        actual = self.get_status(instance_id)
        if actual != expected_status:
            raise WorkflowAssertionError(
                f"实例 {instance_id} 终态不符：expected={expected_status}, actual={actual}"
            )
        pending = self.get_pending_tasks(instance_id)
        if pending:
            raise WorkflowAssertionError(
                f"终态实例 {instance_id} 存在残留待办任务：{pending}"
            )

    def assert_graph_node_state(
        self,
        instance_id: int,
        node_key: str,
        expected_state: str,
        *,
        expected_route_source: Optional[str] = None,
    ) -> dict[str, Any]:
        preview = self.get_graph_preview(instance_id)
        nodes = preview.get("nodes") or {}
        node = nodes.get(node_key)
        if not isinstance(node, dict):
            raise WorkflowAssertionError(f"运行图预览中缺少节点 {node_key}：{list(nodes.keys())}")
        if node.get("state") != expected_state:
            raise WorkflowAssertionError(
                f"节点 {node_key} 状态不符：expected={expected_state}, actual={node.get('state')} node={node}"
            )
        if expected_route_source is not None and node.get("routeSource") != expected_route_source:
            raise WorkflowAssertionError(
                f"节点 {node_key} 预测来源不符：expected={expected_route_source}, actual={node.get('routeSource')}"
            )
        return node
