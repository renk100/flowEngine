"""用户端个人工作台、分层表单建模、审批字段权限与版本升级回填用例（W 组）。"""

from __future__ import annotations

import uuid

from ..client import WorkflowAssertionError, WorkflowClient
from ..definitions import DefinitionCache
from ..registry import case


def _expense_schema_v1() -> dict:
    return {
        "fields": [
            {"key": "applicant", "label": "申请人", "type": "TEXT", "required": True},
            {"key": "region", "label": "区域", "type": "TEXT", "required": False},
            {"key": "secret", "label": "内部机密", "type": "TEXT", "required": False},
            {"key": "comment", "label": "审批意见", "type": "TEXTAREA", "required": False},
            {
                "key": "items",
                "label": "费用明细",
                "type": "SUB_TABLE",
                "required": True,
                "maxRows": 20,
                "columns": [
                    {"key": "price", "label": "单价", "type": "CURRENCY", "required": True, "scale": 2},
                    {"key": "qty", "label": "数量", "type": "NUMBER", "required": True, "scale": 0},
                    {"key": "note", "label": "备注", "type": "TEXT", "required": False},
                ],
            },
            {
                "key": "total",
                "label": "合计",
                "type": "COMPUTED",
                "scale": 2,
                "computeExpr": "sum(items.price * items.qty)",
            },
            {
                "key": "files",
                "label": "发票链接",
                "type": "ATTACHMENT",
                "maxFiles": 5,
                "maxSizeBytes": 5 * 1024 * 1024,
            },
        ]
    }


def _ensure_published_form(client: WorkflowClient, form_key: str, name: str, schema: dict) -> dict:
    res = client.request("POST", "/api/v1/forms", json_body={
        "formKey": form_key,
        "name": name,
        "schema": schema,
        "description": "L3 suite form",
    })
    draft = client.assert_ok(res, f"创建表单草稿 {form_key}")
    pub_res = client.request("POST", f"/api/v1/forms/{draft['id']}/publish")
    return client.assert_ok(pub_res, f"发布表单 {form_key}")


def _form_process_v1(form_key: str, form_version: int) -> dict:
    return {
        "startNodeKey": "start",
        "variableMode": "USED_ONLY",
        "startFormKey": form_key,
        "startFormVersion": form_version,
        "titleTemplate": "{{applicant}} 报销 {{total}}",
        "approvalLayout": "SPLIT",
        "nodes": [
            {"key": "start", "name": "开始", "type": "START", "edges": [{"target": "ap1"}]},
            {
                "key": "ap1",
                "name": "主管审批",
                "type": "APPROVAL",
                "strategy": "OR_SIGN",
                "assignees": [88],
                "form": {
                    "defaultAccess": "READONLY",
                    "validateOnReject": False,
                    "fieldPermissions": {
                        "secret": {"access": "HIDDEN"},
                        "comment": {"access": "EDITABLE", "required": True},
                    },
                },
                "edges": [{"target": "end"}],
            },
            {"key": "end", "name": "结束", "type": "END"},
        ],
    }


def _form_process_v2(form_key: str, form_version: int) -> dict:
    return {
        "startNodeKey": "start",
        "variableMode": "USED_ONLY",
        "startFormKey": form_key,
        "startFormVersion": form_version,
        "declaredVariables": ["complianceCode"],
        "nodes": [
            {"key": "start", "name": "开始", "type": "START", "edges": [{"target": "ap1"}]},
            {
                "key": "ap1",
                "name": "主管审批",
                "type": "APPROVAL",
                "strategy": "OR_SIGN",
                "assignees": [88],
                "form": {
                    "defaultAccess": "READONLY",
                    "fieldPermissions": {
                        "secret": {"access": "HIDDEN"},
                        "comment": {"access": "EDITABLE", "required": True},
                    },
                },
                "edges": [{"target": "gw"}],
            },
            {
                "key": "gw",
                "name": "区域分流",
                "type": "EXCLUSIVE_GATEWAY",
                "edges": [
                    {"target": "end", "condition": "region == 'OVERSEAS'"},
                    {"target": "end", "condition": "region != 'OVERSEAS'"},
                ],
            },
            {"key": "end", "name": "结束", "type": "END"},
        ],
    }


@case(id="W-01", group="W", title="个人工作台隔离、已读/未读与抄送预留", tags=["portal", "smoke"])
def case_my_workspace_portal(client: WorkflowClient, defs: DefinitionCache) -> None:
    bad = client.request("GET", "/api/v1/my/summary", headers={"X-Operator-Id": "0"})
    if bad.success:
        raise WorkflowAssertionError("X-Operator-Id=0 不应通过个人工作台鉴权")

    summary = client.assert_ok(client.request("GET", "/api/v1/my/summary"), "查询个人工作台汇总")
    for key in ("todoTotal", "todoUnread", "todoRead", "initiatedRunning"):
        if key not in summary:
            raise WorkflowAssertionError(f"/api/v1/my/summary 缺少字段 {key}: {summary}")

    cc = client.assert_ok(client.request("GET", "/api/v1/my/tasks?category=CC"), "查询抄送预留列表")
    if cc:
        raise WorkflowAssertionError(f"一期抄送应返回空列表，实际={cc}")


@case(id="W-02", group="W", title="分层表单建模不可变发布与预览求值", tags=["form", "smoke"])
def case_form_modeling_and_preview(client: WorkflowClient, defs: DefinitionCache) -> None:
    form_key = f"suite_form_{uuid.uuid4().hex[:8]}"
    pub = _ensure_published_form(client, form_key, "L3 测试表单", _expense_schema_v1())

    upd = client.request("PUT", f"/api/v1/forms/{pub['id']}", json_body={
        "formKey": form_key,
        "name": "篡改名称",
        "schema": _expense_schema_v1(),
    })
    if upd.status != 409 and upd.error_code != "WF-3204":
        raise WorkflowAssertionError(f"已发布表单原地修改应返回 409/WF-3204，实际={upd.status}/{upd.error_code}")

    preview = client.assert_ok(client.request("POST", "/api/v1/forms/evaluate-preview", json_body={
        "schema": _expense_schema_v1(),
        "data": {"items": [{"price": "120.5", "qty": 2}, {"price": 50, "qty": 1}]},
    }), "表单预览重算")
    if float(preview.get("data", preview).get("total", -1)) != 291.0:
        raise WorkflowAssertionError(f"预览重算 total 应为 291.0，实际={preview}")


@case(id="W-03", group="W", title="表单绑定发起、HIDDEN 剥离与已读状态", tags=["portal", "form"])
def case_form_binding_hidden_and_read(client: WorkflowClient, defs: DefinitionCache) -> None:
    suffix = uuid.uuid4().hex[:8]
    form_key = f"suite_bind_{suffix}"
    pub = _ensure_published_form(client, form_key, "L3 绑定报销单", _expense_schema_v1())
    dep = client.assert_ok(client.request("POST", "/api/v1/definitions/deploy", json_body={
        "keyName": f"suite-bind-{suffix}",
        "name": "L3 绑定流程",
        "definitionJson": json_dumps(_form_process_v1(form_key, pub["version"])),
    }), "部署绑定表单流程")

    start_res = client.request("POST", "/api/v1/instances/start", json_body={
        "processDefId": dep["id"],
        "definitionVersion": dep["version"],
        "startedBy": 88,
        "businessKey": client.new_business_key(),
        "formData": {
            "applicant": "张三",
            "region": "OVERSEAS",
            "secret": "INTERNAL-ONLY",
            "items": [{"price": 100, "qty": 3, "note": "差旅"}],
            "files": [{"name": "inv.pdf", "url": "https://files.example.com/inv.pdf", "sizeBytes": 1024}],
        },
    })
    started = client.assert_ok(start_res, "携带 formData 发起实例")
    inst_id = int(started["instanceId"])
    tasks = client.await_pending_tasks(inst_id, node_key="ap1", min_count=1)
    task_id = int(tasks[0]["id"])

    form_view = client.assert_ok(client.request("GET", f"/api/v1/tasks/{task_id}/form"), "查询审批表单")
    if "secret" in (form_view.get("data") or {}):
        raise WorkflowAssertionError(f"HIDDEN 字段 secret 不应返回在 data 中：{form_view}")

    client.assert_ok(client.request("POST", f"/api/v1/my/tasks/{task_id}/read"), "标记任务已读")
    client.assert_ok(client.request("POST", f"/api/v1/tasks/{task_id}/approve", json_body={
        "commandId": client.new_command_id(),
        "opinion": "通过",
        "formPatch": {"comment": "核验通过"},
        "baseRevisionId": form_view.get("currentRevisionId"),
    }), "提交表单审批")
    client.await_status(inst_id, "COMPLETED")
    client.assert_terminal_clean(inst_id)


@case(id="W-04", group="W", title="流程定义 v1→v2 差异对比、Dry-Run 与在途升级回填", tags=["form", "upgrade"])
def case_definition_upgrade_and_backfill(client: WorkflowClient, defs: DefinitionCache) -> None:
    suffix = uuid.uuid4().hex[:8]
    form_key = f"suite_upg_{suffix}"
    proc_key = f"suite-upg-{suffix}"
    pub = _ensure_published_form(client, form_key, "L3 升级报销单", _expense_schema_v1())

    v1 = client.assert_ok(client.request("POST", "/api/v1/definitions/deploy", json_body={
        "keyName": proc_key,
        "name": "L3 升级流程 v1",
        "definitionJson": json_dumps(_form_process_v1(form_key, pub["version"])),
    }), "部署 v1")
    v2 = client.assert_ok(client.request("POST", "/api/v1/definitions/deploy", json_body={
        "keyName": proc_key,
        "name": "L3 升级流程 v2",
        "definitionJson": json_dumps(_form_process_v2(form_key, pub["version"])),
    }), "部署 v2")

    diff = client.assert_ok(
        client.request("GET", f"/api/v1/definitions/{v2['id']}/diff?fromDefId={v1['id']}"),
        "版本差异对比",
    )
    if "region" not in (diff.get("addedRootVariables") or []):
        raise WorkflowAssertionError(f"diff 应识别新增变量 region：{diff}")

    started = client.assert_ok(client.request("POST", "/api/v1/instances/start", json_body={
        "processDefId": v1["id"],
        "definitionVersion": v1["version"],
        "startedBy": 88,
        "businessKey": client.new_business_key(),
        "formData": {
            "applicant": "李四",
            "region": "OVERSEAS",
            "items": [{"price": 200, "qty": 1}],
        },
    }), "发起 v1 实例")
    inst_id = int(started["instanceId"])
    client.await_pending_tasks(inst_id, node_key="ap1", min_count=1)

    dry = client.assert_ok(client.request("POST", f"/api/v1/definitions/{v2['id']}/upgrade-instances", json_body={
        "sourceDefId": v1["id"],
        "instanceIds": [inst_id],
        "dryRun": True,
        "jobKey": f"dry-{suffix}",
    }), "升级 Dry-Run 预检")
    if dry.get("succeededCount", 0) < 1:
        raise WorkflowAssertionError(f"Dry-Run 应兼容该实例：{dry}")

    live = client.assert_ok(client.request("POST", f"/api/v1/definitions/{v2['id']}/upgrade-instances", json_body={
        "sourceDefId": v1["id"],
        "instanceIds": [inst_id],
        "dryRun": False,
        "jobKey": f"live-{suffix}",
    }), "执行在途实例升级")
    if live.get("succeededCount", 0) != 1:
        raise WorkflowAssertionError(f"正式升级应成功 1 条：{live}")


def json_dumps(obj: dict) -> str:
    import json

    return json.dumps(obj, ensure_ascii=False)
