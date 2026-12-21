#!/usr/bin/env python3
"""压测/功能脚本共用的自包含流程定义与部署辅助。

默认目标地址统一为 http://127.0.0.1:8080，可通过参数或 WORKFLOW_BASE_URL 覆盖。
功能场景定义不依赖库中已有业务定义：运行前动态部署子流程定义与父流程定义。
"""
import json
import os
import uuid

import requests

DEFAULT_BASE_URL = "http://127.0.0.1:8080"
DEFAULT_TENANT_ID = "default"
DEFAULT_OPERATOR_ID = "88"
TASK_PENDING, TASK_APPROVED, TASK_REJECTED, TASK_TRANSFERRED, TASK_VOIDED = 0, 1, 2, 3, 4


def resolve_base_url(explicit=None):
    """解析服务基地址：显式参数优先，其次 WORKFLOW_BASE_URL，最后默认 8080。"""
    return (explicit or os.environ.get("WORKFLOW_BASE_URL") or DEFAULT_BASE_URL).rstrip("/")


def resolve_tenant_id(explicit=None):
    """解析默认租户头：显式参数 > WORKFLOW_TENANT_ID > default。"""
    return (explicit or os.environ.get("WORKFLOW_TENANT_ID") or DEFAULT_TENANT_ID).strip()


def resolve_operator_id(explicit=None):
    """解析默认操作人头：显式参数 > WORKFLOW_OPERATOR_ID > 88。"""
    val = explicit if explicit is not None else os.environ.get("WORKFLOW_OPERATOR_ID")
    return str(val if val is not None and str(val).strip() else DEFAULT_OPERATOR_ID).strip()


def default_headers(tenant_id=None, operator_id=None, content_type=True):
    """构造压测/功能脚本通用请求头（含 X-Tenant-Id 与 X-Operator-Id）。"""
    headers = {
        "Connection": "keep-alive",
        "X-Tenant-Id": resolve_tenant_id(tenant_id),
        "X-Operator-Id": resolve_operator_id(operator_id),
    }
    if content_type:
        headers["Content-Type"] = "application/json"
    return headers


def deploy_definition(base_url, key_name, name, definition, tenant_id=None, operator_id=None):
    """部署流程定义并返回 (processDefId, version)；HTTP 或业务失败直接抛出异常。"""
    response = requests.post(
        base_url.rstrip("/") + "/api/v1/definitions/deploy",
        json={"keyName": key_name, "name": name, "definitionJson": json.dumps(definition, ensure_ascii=False)},
        headers=default_headers(tenant_id=tenant_id, operator_id=operator_id),
        timeout=30,
    )
    try:
        payload = response.json()
    except ValueError:
        payload = {}
    if response.status_code != 200 or payload.get("success") is False:
        raise RuntimeError(
            f"部署定义失败 key={key_name} status={response.status_code} body={payload}")
    data = payload["data"]
    return data["id"], data.get("version", 1)


def functional_child_definition():
    """功能子流程定义：5 人会签（10-14），用于验证子流程派生、聚合查询与变量回写。"""
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "transitionMode": "SYNC",
        "nodes": [
            {"key": "start", "name": "开始", "type": "START", "edges": [{"target": "approve"}]},
            {"key": "approve", "name": "子流程审批", "type": "APPROVAL", "strategy": "COUNTERSIGN",
             "assignees": [10, 11, 12, 13, 14], "edges": [{"target": "end"}]},
            {"key": "end", "name": "结束", "type": "END", "edges": []},
        ],
    }


def functional_parent_definition(child_key):
    """功能父流程定义：会签 → 独立实例子流程 → 排他网关分支 → 会签汇集 → 结束。"""
    return {
        "processDefId": 0,
        "version": 1,
        "startNodeKey": "start",
        "transitionMode": "SYNC",
        "nodes": [
            {"key": "start", "name": "开始", "type": "START", "edges": [{"target": "approve"}]},
            {"key": "approve", "name": "审批节点1", "type": "APPROVAL", "strategy": "COUNTERSIGN",
             "assignees": [77, 770, 771], "edges": [{"target": "subprocess3"}]},
            {"key": "subprocess3", "name": "子流程", "type": "SUBPROCESS",
             "subProcessKeys": [child_key],
             "completionCondition": "ALL",
             "writebackVariables": ["ack"],
             "onErrorPolicy": "WAIT",
             "edges": [{"target": "exclusivegateway3697"}]},
            {"key": "exclusivegateway3697", "name": "网关", "type": "EXCLUSIVE_GATEWAY",
             "edges": [
                 {"target": "approval5528", "condition": "ack > 2"},
                 {"target": "approval3329", "condition": "ack <= 2"},
             ]},
            {"key": "approval5528", "name": "会签节点", "type": "APPROVAL", "strategy": "COUNTERSIGN",
             "assignees": [80, 81], "edges": [{"target": "approval2794"}]},
            {"key": "approval3329", "name": "或签节点", "type": "APPROVAL", "strategy": "OR_SIGN",
             "assignees": [90, 91], "edges": [{"target": "approval2794"}]},
            {"key": "approval2794", "name": "末节点会签", "type": "APPROVAL", "strategy": "COUNTERSIGN",
             "assignees": [100, 101], "edges": [{"target": "end"}]},
            {"key": "end", "name": "结束", "type": "END", "edges": []},
        ],
    }


def deploy_functional_scenario(base_url):
    """动态部署子/父流程定义，返回父定义 id/version 与子定义 key/id。"""
    suffix = uuid.uuid4().hex[:8]
    child_key = f"func-child-{suffix}"
    child_id, _ = deploy_definition(base_url, child_key, "功能子流程", functional_child_definition())
    parent_id, parent_version = deploy_definition(
        base_url, f"func-parent-{suffix}", "功能父流程", functional_parent_definition(child_key))
    return {
        "parentDefId": parent_id,
        "parentVersion": parent_version,
        "childDefId": child_id,
        "childKey": child_key,
    }
