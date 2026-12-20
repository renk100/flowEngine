"""可复用流程定义构造器与线程安全 DefinitionCache（单次运行内按模板名只部署一次）。"""

from __future__ import annotations

import threading
import uuid
from typing import Any, Callable

from .client import WorkflowClient


class DefinitionCache:
    """并发安全的流程定义部署缓存：避免 --workers N 重复部署同一模板。"""

    def __init__(self, client: WorkflowClient, *, run_id: str | None = None) -> None:
        self._client = client
        self._run_id = run_id or uuid.uuid4().hex[:8]
        self._cache: dict[str, Any] = {}
        self._key_locks: dict[str, threading.Lock] = {}
        self._global_lock = threading.Lock()

    @property
    def run_id(self) -> str:
        return self._run_id

    def _lock_for(self, logical_name: str) -> threading.Lock:
        with self._global_lock:
            lock = self._key_locks.get(logical_name)
            if lock is None:
                lock = threading.Lock()
                self._key_locks[logical_name] = lock
            return lock

    def ensure(
        self,
        logical_name: str,
        display_name: str,
        builder: Callable[[], dict[str, Any]],
    ) -> dict[str, Any]:
        """按逻辑名返回已部署定义 {id, version, keyName}；未部署时加锁仅部署一次。"""
        with self._lock_for(logical_name):
            if logical_name in self._cache:
                return self._cache[logical_name]
            key_name = f"suite-{logical_name}-{self._run_id}"
            deployed = self._client.deploy_definition(key_name, display_name, builder())
            entry = {
                "id": int(deployed["id"]),
                "version": int(deployed.get("version", 1)),
                "keyName": deployed.get("keyName", key_name),
            }
            self._cache[logical_name] = entry
            return entry

    def ensure_bundle(
        self,
        logical_name: str,
        installer: Callable[[WorkflowClient, str], dict[str, Any]],
    ) -> dict[str, Any]:
        """用于父/子流程组合定义：整个定义包只部署一次并缓存。"""
        with self._lock_for(logical_name):
            if logical_name in self._cache:
                return self._cache[logical_name]
            value = installer(self._client, self._run_id)
            self._cache[logical_name] = value
            return value


# ==================== 通用定义构造器（与 JsonDefinitionCompiler 契约对齐） ====================


def countersign_def(assignees: list[int] | None = None, *, recall_strategy: str = "SELF_ONLY") -> dict[str, Any]:
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "transitionMode": "SYNC",
        "nodes": [
            {"key": "start", "name": "开始", "type": "START", "edges": [{"target": "cs1"}]},
            {
                "key": "cs1",
                "name": "会签审批",
                "type": "APPROVAL",
                "strategy": "COUNTERSIGN",
                "recallStrategy": recall_strategy,
                "assignees": assignees or [88, 100, 101],
                "edges": [{"target": "end"}],
            },
            {"key": "end", "name": "结束", "type": "END", "edges": []},
        ],
    }


def or_sign_def(assignees: list[int] | None = None) -> dict[str, Any]:
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "transitionMode": "SYNC",
        "nodes": [
            {"key": "start", "name": "开始", "type": "START", "edges": [{"target": "orAp"}]},
            {
                "key": "orAp",
                "name": "或签审批",
                "type": "APPROVAL",
                "strategy": "OR_SIGN",
                "assignees": assignees or [88, 100],
                "edges": [{"target": "end"}],
            },
            {"key": "end", "name": "结束", "type": "END", "edges": []},
        ],
    }


def feel_gateway_def() -> dict[str, Any]:
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "transitionMode": "SYNC",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "gw1"}]},
            {
                "key": "gw1",
                "type": "EXCLUSIVE_GATEWAY",
                "edges": [
                    {"target": "highAp", "condition": 'amount >= 1000 and level in ["P7", "P8"]'},
                    {"target": "lowAp"},
                ],
            },
            {"key": "highAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{"target": "end"}]},
            {"key": "lowAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{"target": "end"}]},
            {"key": "end", "type": "END", "edges": []},
        ],
    }


def recall_join_def() -> dict[str, Any]:
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "allowRecallAfterComplete": True,
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "pg"}]},
            {"key": "pg", "type": "PARALLEL_GATEWAY", "edges": [{"target": "b1"}, {"target": "b2"}]},
            {"key": "b1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{"target": "jg"}]},
            {"key": "b2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{"target": "jg"}]},
            {"key": "jg", "type": "JOIN_GATEWAY", "edges": [{"target": "after"}]},
            {"key": "after", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{"target": "end"}]},
            {"key": "end", "type": "END", "edges": []},
        ],
    }


def recall_cross_node_countersign_def(recall_strategy: str) -> dict[str, Any]:
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "ap1"}]},
            {
                "key": "ap1",
                "type": "APPROVAL",
                "strategy": "COUNTERSIGN",
                "recallStrategy": recall_strategy,
                "assignees": [88, 100],
                "edges": [{"target": "ap2"}],
            },
            {"key": "ap2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{"target": "end"}]},
            {"key": "end", "type": "END", "edges": []},
        ],
    }


def return_policy_def() -> dict[str, Any]:
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "apA"}]},
            {"key": "apA", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{"target": "apB"}]},
            {"key": "apB", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{"target": "apC"}]},
            {
                "key": "apC",
                "type": "APPROVAL",
                "strategy": "OR_SIGN",
                "assignees": [101],
                "returnPolicy": {
                    "enabled": True,
                    "mode": "USER_SELECT",
                    "assigneeMode": "CONFIGURED_ASSIGNEES",
                    "allowReturnToStart": True,
                },
                "edges": [{"target": "end"}],
            },
            {"key": "end", "type": "END", "edges": []},
        ],
    }


def designation_feel_def() -> dict[str, Any]:
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "ap1"}]},
            {
                "key": "ap1",
                "type": "APPROVAL",
                "strategy": "OR_SIGN",
                "assignees": [88],
                "designations": [
                    {"targetNodeKey": "gw1", "type": "GATEWAY_BRANCH", "required": False},
                    {"targetNodeKey": "smallAp", "type": "ASSIGNEE", "required": False, "multiple": True},
                ],
                "edges": [{"target": "gw1"}],
            },
            {
                "key": "gw1",
                "type": "EXCLUSIVE_GATEWAY",
                "edges": [
                    {"target": "bigAp", "condition": "amount > 1000"},
                    {"target": "smallAp"},
                ],
            },
            {"key": "bigAp", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [201, 202], "edges": [{"target": "end"}]},
            {"key": "smallAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [301], "edges": [{"target": "end"}]},
            {"key": "end", "type": "END", "edges": []},
        ],
    }


def simple_child_def(node_key: str = "a1", assignee: int = 88) -> dict[str, Any]:
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": node_key}]},
            {"key": node_key, "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [assignee], "edges": [{"target": "end"}]},
            {"key": "end", "type": "END", "edges": []},
        ],
    }


def install_nested_4way_replica(client: WorkflowClient, run_id: str) -> dict[str, Any]:
    """部署复刻 409951995227537408 的 3 子流程 + 父流程（并行 + 嵌套包容 + ANY 自动取消 + 双层 Join）。"""
    child_keys = []
    for idx in range(1, 4):
        key = f"suite-m01-child{idx}-{run_id}"
        client.deploy_definition(key, f"M-01 子流程{idx}", simple_child_def("a1", 88))
        child_keys.append(key)

    parent_key = f"suite-m01-parent-{run_id}"
    parent_def = {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "pg0"}]},
            {
                "key": "pg0",
                "type": "PARALLEL_GATEWAY",
                "edges": [{"target": "sub01"}, {"target": "ig1"}, {"target": "outerA"}, {"target": "outerB"}],
            },
            {
                "key": "sub01",
                "type": "SUBPROCESS",
                "subProcessKeys": child_keys,
                "completionCondition": "ANY",
                "cancelRemainingOnComplete": True,
                "edges": [{"target": "join0"}],
            },
            {"key": "ig1", "type": "INCLUSIVE_GATEWAY", "edges": [{"target": "in1"}, {"target": "in2"}]},
            {"key": "in1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{"target": "joinIn"}]},
            {"key": "in2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{"target": "joinIn"}]},
            {"key": "joinIn", "type": "JOIN_GATEWAY", "edges": [{"target": "join0"}]},
            {"key": "outerA", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{"target": "join0"}]},
            {"key": "outerB", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102], "edges": [{"target": "join0"}]},
            {"key": "join0", "type": "JOIN_GATEWAY", "edges": [{"target": "after"}]},
            {"key": "after", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{"target": "end"}]},
            {"key": "end", "type": "END", "edges": []},
        ],
    }
    deployed = client.deploy_definition(parent_key, "M-01 复刻父流程", parent_def)
    return {"id": int(deployed["id"]), "version": int(deployed.get("version", 1)), "childKeys": child_keys}


def three_level_nested_fork_join_def() -> dict[str, Any]:
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "pg1"}]},
            {"key": "pg1", "type": "PARALLEL_GATEWAY", "edges": [{"target": "pg2"}, {"target": "l1b"}]},
            {"key": "pg2", "type": "PARALLEL_GATEWAY", "edges": [{"target": "pg3"}, {"target": "l2b"}]},
            {"key": "pg3", "type": "PARALLEL_GATEWAY", "edges": [{"target": "l3a"}, {"target": "l3b"}]},
            {"key": "l3a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{"target": "jg3"}]},
            {"key": "l3b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{"target": "jg3"}]},
            {"key": "jg3", "type": "JOIN_GATEWAY", "edges": [{"target": "jg2"}]},
            {"key": "l2b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{"target": "jg2"}]},
            {"key": "jg2", "type": "JOIN_GATEWAY", "edges": [{"target": "jg1"}]},
            {"key": "l1b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102], "edges": [{"target": "jg1"}]},
            {"key": "jg1", "type": "JOIN_GATEWAY", "edges": [{"target": "finalAp"}]},
            {"key": "finalAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{"target": "end"}]},
            {"key": "end", "type": "END", "edges": []},
        ],
    }


def single_branch_inner_join_def() -> dict[str, Any]:
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "pgOuter"}]},
            {"key": "pgOuter", "type": "PARALLEL_GATEWAY", "edges": [{"target": "igInner"}, {"target": "outerAp"}]},
            {
                "key": "igInner",
                "type": "INCLUSIVE_GATEWAY",
                "edges": [{"target": "inA", "condition": "x > 0"}, {"target": "inB", "condition": "y > 0"}],
            },
            {"key": "inA", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{"target": "jgInner"}]},
            {"key": "inB", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{"target": "jgInner"}]},
            {"key": "jgInner", "type": "JOIN_GATEWAY", "edges": [{"target": "jgOuter"}]},
            {"key": "outerAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{"target": "jgOuter"}]},
            {"key": "jgOuter", "type": "JOIN_GATEWAY", "edges": [{"target": "end"}]},
            {"key": "end", "type": "END", "edges": []},
        ],
    }


def install_parallel_async_subprocess(client: WorkflowClient, run_id: str) -> dict[str, Any]:
    """部署并行分支 + 异步不阻塞子流程（waitForCompletion=false）+ 兄弟汇聚组合定义。"""
    child_key = f"suite-m02-async-child-{run_id}"
    client.deploy_definition(child_key, "M-02 异步子流程", simple_child_def("childAp", 88))
    parent_key = f"suite-m02-async-parent-{run_id}"
    parent_def = {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "pg"}]},
            {"key": "pg", "type": "PARALLEL_GATEWAY", "edges": [{"target": "asyncSub"}, {"target": "sibling"}]},
            {
                "key": "asyncSub",
                "type": "SUBPROCESS",
                "subProcessKeys": [child_key],
                "completionCondition": "ALL",
                "waitForCompletion": False,
                "edges": [{"target": "jg"}],
            },
            {"key": "sibling", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{"target": "jg"}]},
            {"key": "jg", "type": "JOIN_GATEWAY", "edges": [{"target": "after"}]},
            {"key": "after", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{"target": "end"}]},
            {"key": "end", "type": "END", "edges": []},
        ],
    }
    deployed = client.deploy_definition(parent_key, "M-02 异步子流程父流程", parent_def)
    return {"id": int(deployed["id"]), "version": int(deployed.get("version", 1)), "childKey": child_key}


def install_sync_any_subprocess(client: WorkflowClient, run_id: str) -> dict[str, Any]:
    """部署同步 ANY 多子流程（完成 1 个自动取消剩余兄弟）定义。"""
    child_keys = []
    for idx in range(1, 4):
        key = f"suite-f04-child{idx}-{run_id}"
        client.deploy_definition(key, f"F-04 子流程{idx}", simple_child_def("a1", 88))
        child_keys.append(key)
    parent_key = f"suite-f04-parent-{run_id}"
    parent_def = {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "subAny"}]},
            {
                "key": "subAny",
                "type": "SUBPROCESS",
                "subProcessKeys": child_keys,
                "completionCondition": "ANY",
                "cancelRemainingOnComplete": True,
                "edges": [{"target": "after"}],
            },
            {"key": "after", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{"target": "end"}]},
            {"key": "end", "type": "END", "edges": []},
        ],
    }
    deployed = client.deploy_definition(parent_key, "F-04 同步 ANY 子流程", parent_def)
    return {"id": int(deployed["id"]), "version": int(deployed.get("version", 1)), "childKeys": child_keys}


def install_return_feel_designation_composite(client: WorkflowClient, run_id: str) -> dict[str, Any]:
    """部署 M-03：退回直送 + FEEL + 网关指派覆盖 + 跨节点 ALL_NODE_TASKS 撤回。"""
    def_obj = {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "nodes": [
            {"key": "start", "type": "START", "edges": [{"target": "ap1"}]},
            {
                "key": "ap1",
                "type": "APPROVAL",
                "strategy": "COUNTERSIGN",
                "recallStrategy": "ALL_NODE_TASKS",
                "assignees": [88, 100],
                "designations": [
                    {"targetNodeKey": "gw1", "type": "GATEWAY_BRANCH", "required": False},
                ],
                "edges": [{"target": "gw1"}],
            },
            {
                "key": "gw1",
                "type": "EXCLUSIVE_GATEWAY",
                "edges": [
                    {"target": "highAp", "condition": 'amount >= 1000 and level in ["P7", "P8"]'},
                    {"target": "lowAp"},
                ],
            },
            {
                "key": "highAp",
                "type": "APPROVAL",
                "strategy": "OR_SIGN",
                "assignees": [101],
                "returnPolicy": {"enabled": True, "mode": "USER_SELECT", "allowReturnToStart": True},
                "edges": [{"target": "end"}],
            },
            {
                "key": "lowAp",
                "type": "APPROVAL",
                "strategy": "OR_SIGN",
                "assignees": [102],
                "returnPolicy": {"enabled": True, "mode": "USER_SELECT", "allowReturnToStart": True},
                "edges": [{"target": "end"}],
            },
            {"key": "end", "type": "END", "edges": []},
        ],
    }
    deployed = client.deploy_definition(f"suite-m03-{run_id}", "M-03 复合场景", def_obj)
    return {"id": int(deployed["id"]), "version": int(deployed.get("version", 1))}
