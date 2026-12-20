#!/usr/bin/env python3
"""全接口功能完整性验证：逐端点调用并断言语义，输出 PASS/FAIL + 延迟。

覆盖：定义管理(5)、实例生命周期与集群(9)、审批动作(8)、批量审批(1)、任务上下文(1)、
查询(7)、异步流转(3)、管理面(2)。
用法: python3 scripts/api_functional_test.py [--base-url http://127.0.0.1:8080]
"""
import argparse
import http.client
import json
import threading
import time
import uuid
from urllib.parse import urlsplit

from test_definitions import resolve_base_url

_conn = threading.local()
_results = []


def _get_conn(netloc):
    c = getattr(_conn, "c", None)
    if c is None or getattr(_conn, "key", None) != netloc:
        if c is not None:
            c.close()
        c = http.client.HTTPConnection(netloc, timeout=30)
        _conn.c = c
        _conn.key = netloc
    return c


def request(method, url, payload=None, timeout=30.0):
    parsed = urlsplit(url)
    path = parsed.path or "/"
    if parsed.query:
        path += "?" + parsed.query
    started = time.perf_counter_ns()
    body = json.dumps(payload).encode() if payload is not None else None
    try:
        c = _get_conn(parsed.netloc)
        c.request(method, path, body=body,
                  headers={"Content-Type": "application/json", "Connection": "keep-alive"})
        resp = c.getresponse()
        raw = resp.read().decode()
        data = json.loads(raw) if raw else {}
        return (time.perf_counter_ns() - started) / 1_000_000, resp.status, data
    except Exception as e:
        c = getattr(_conn, "c", None)
        if c is not None:
            c.close()
        _conn.c = None
        _conn.key = None
        return (time.perf_counter_ns() - started) / 1_000_000, 599, {"success": False, "message": str(e)}


def check(name, ok, lat, detail=""):
    _results.append((name, ok, lat))
    mark = "PASS" if ok else "FAIL"
    print(f"[{mark}] {name}  ({lat:.1f}ms)  {detail if not ok else ''}")


def full(name, method, url, payload=None, need_success=True, extra_assert=None, timeout=30.0):
    ms, status, data = request(method, url, payload, timeout=timeout)
    ok = (status == 200) and (need_success != (data.get("success") is False))
    detail = (f"status={status} msg={data.get('message') or data.get('error') or data.get('errorMessage') or ''}"
              if not ok else "")
    if ok and extra_assert:
        try:
            extra_assert(data)
        except AssertionError as e:
            ok = False
            detail = f"assert: {e}"
    check(name, ok, ms, detail)
    return data


SYNC_DEF = json.dumps({
    "processDefId": 0, "version": 1, "startNodeKey": "start", "transitionMode": "SYNC",
    "nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "COUNTERSIGN",
         "assignees": [0, 88],
         "edges": [{"target": "gw"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "gw", "type": "EXCLUSIVE_GATEWAY",
         "edges": [{"target": "a2", "condition": "amount > 1000"}, {"target": "a3"}]},
        {"key": "a2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [0],
         "edges": [{"target": "end"}]},
        {"key": "a3", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [0],
         "edges": [{"target": "end"}]},
        {"key": "end", "type": "END", "edges": []},
    ]
})

ASYNC_DEF = json.dumps({
    "processDefId": 0, "version": 1, "startNodeKey": "start", "transitionMode": "ASYNC",
    "nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [0],
         "edges": [{"target": "end"}]},
        {"key": "end", "type": "END", "edges": []},
    ]
})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=None,
                    help="服务地址（默认取 WORKFLOW_BASE_URL，否则 http://127.0.0.1:8080）")
    args = ap.parse_args()
    base = resolve_base_url(args.base_url)

    # ---------- ① 定义管理 ----------
    d = full("deploy SYNC 定义", "POST", base + "/api/v1/definitions/deploy",
             {"keyName": "fun-sync-" + uuid.uuid4().hex[:6], "name": "fn sync",
              "definitionJson": SYNC_DEF}, extra_assert=lambda r: r["data"]["id"])
    sync_def_id = d["data"]["id"]
    async_deploy = full("deploy ASYNC 定义", "POST", base + "/api/v1/definitions/deploy",
                        {"keyName": "fun-async-" + uuid.uuid4().hex[:6], "name": "fn async",
                         "definitionJson": ASYNC_DEF}, extra_assert=lambda r: r["data"]["id"])
    async_def = async_deploy["data"]["id"]
    full("GET /definitions 列表", "GET", base + "/api/v1/definitions")
    full("GET /definitions/{id} 详情", "GET", base + f"/api/v1/definitions/{sync_def_id}")

    # ---------- ② 实例发起（SYNC）与生命周期查询 ----------
    d = full("start 实例(SYNC)", "POST", base + "/api/v1/instances/start",
             {"processDefId": sync_def_id, "definitionVersion": 1, "startedBy": 88,
              "variables": {"amount": 500, "seq": "fn1"},
              "businessKey": "fn-" + uuid.uuid4().hex},
             extra_assert=lambda r: r["data"]["instanceId"])
    inst = d["data"]["instanceId"]
    full("GET /instances/{id} 详情", "GET", base + f"/api/v1/instances/{inst}")
    full("GET /instances/{id}/status", "GET", base + f"/api/v1/instances/{inst}/status")
    full("GET /instances/{id}/current-nodes", "GET", base + f"/api/v1/instances/{inst}/current-nodes")
    full("GET /instances/{id}/variables", "GET", base + f"/api/v1/instances/{inst}/variables")
    # records 是弱一致 DB 直读：start 后实例行在 WriteBuffer 窗口（<500ms），延迟后再查
    time.sleep(1.2)
    full("GET /instances/{id}/records", "GET", base + f"/api/v1/instances/{inst}/records",
         extra_assert=lambda r: "data" in r and r["data"] is not None)
    d = full("GET /instances/{id}/tasks", "GET", base + f"/api/v1/instances/{inst}/tasks",
             extra_assert=lambda r: len(r["data"]) == 2)
    full("GET /definitions/{pid}/instances", "GET", base + f"/api/v1/definitions/{sync_def_id}/instances")
    full("GET /cluster/identity", "GET", base + "/api/v1/cluster/identity",
         extra_assert=lambda r: isinstance(r["data"].get("nodeId"), int)
         and isinstance(r["data"].get("shardCount"), int))
    full("GET /cluster/shard-owner", "GET", base + f"/api/v1/cluster/shard-owner?instanceId={inst}",
         extra_assert=lambda r: r["data"].get("instanceId") == inst
         and "ownerNodeId" in r["data"] and "local" in r["data"])

    # ---------- ③ 审批动作：上下文/转办/加签/退回/跳转/撤回/批量驳回 ----------
    # 会签 a1: 两个任务 (assignee 0/88)
    tasks = d["data"]
    task0 = next(t for t in tasks if t["assigneeId"] == 0)
    task88 = next(t for t in tasks if t["assigneeId"] == 88)
    full("GET /tasks/{id}/action-context", "GET",
         base + f"/api/v1/tasks/{task88['id']}/action-context",
         extra_assert=lambda r: r["data"].get("taskId") == task88["id"]
         and r["data"].get("nodeDefKey") == "a1"
         and isinstance(r["data"].get("allowedReturnTargets"), list)
         and "willCompleteNodeOnApprove" in r["data"])
    full("transfer 转办(task0→160)", "POST", base + f"/api/v1/tasks/{task0['id']}/transfer",
         {"commandId": "fn-transfer-" + uuid.uuid4().hex[:8], "targetAssigneeId": 160})
    full("add-sign 加签(task88→AFTER)", "POST", base + f"/api/v1/instances/{inst}/add-sign",
         {"commandId": "fn-addsign-" + uuid.uuid4().hex[:8], "targetAssigneeId": 160, "position": "AFTER",
          "taskId": task88["id"]})
    d = full("再查 tasks（应含加签新任务）", "GET", base + f"/api/v1/instances/{inst}/tasks",
             extra_assert=lambda r: len(r["data"]) >= 3)
    # 转办后原任务已非 PENDING：选择一条仍待办的任务测试 reject-to-node 退回开始节点（不可退回自身）
    pending_task = next(t for t in d["data"] if t.get("status") == 0)
    full("reject-to-node 退回(a1→start)", "POST", base + f"/api/v1/tasks/{pending_task['id']}/reject-to-node",
         {"commandId": "fn-rejectnode-" + uuid.uuid4().hex[:8], "targetNodeDefKey": "start"})

    # 另一实例做 approve 全流程（网关条件 amount>1000 → a2）
    d = full("start 实例(网关流程)", "POST", base + "/api/v1/instances/start",
             {"processDefId": sync_def_id, "definitionVersion": 1, "startedBy": 88,
              "variables": {"amount": 2000, "seq": "fn2"},
              "businessKey": "fn-" + uuid.uuid4().hex},
             extra_assert=lambda r: r["data"]["instanceId"])
    inst2 = d["data"]["instanceId"]
    d = full("查询 inst2 tasks", "GET", base + f"/api/v1/instances/{inst2}/tasks")
    t0 = next(t for t in d["data"] if t["assigneeId"] == 0)
    t88 = next(t for t in d["data"] if t["assigneeId"] == 88)
    full("approve 会签#1", "POST", base + f"/api/v1/tasks/{t88['id']}/approve",
         {"commandId": "fn-appr-" + uuid.uuid4().hex[:8], "opinion": "ok"})
    full("approve 会签#2(终态→网关)", "POST", base + f"/api/v1/tasks/{t0['id']}/approve",
         {"commandId": "fn-appr2-" + uuid.uuid4().hex[:8], "opinion": "ok"})
    time.sleep(1.0)
    d = full("网关后查询 tasks（应到 a2）", "GET", base + f"/api/v1/instances/{inst2}/tasks",
             extra_assert=lambda r: len(r["data"]) >= 1)
    t = next(x for x in d["data"] if x.get("status") == 0)
    full("approve a2(实例→EN)", "POST", base + f"/api/v1/tasks/{t['id']}/approve",
         {"commandId": "fn-appr3-" + uuid.uuid4().hex[:8], "opinion": "ok"})
    time.sleep(1.0)
    full("inst2 status 应为 COMPLETED", "GET", base + f"/api/v1/instances/{inst2}/status",
         extra_assert=lambda r: r["data"]["status"] == "COMPLETED")

    # 批量驳回（新实例，批量结果保序且逐条返回）
    d = full("start 实例(batch-reject)", "POST", base + "/api/v1/instances/start",
             {"processDefId": sync_def_id, "definitionVersion": 1, "startedBy": 88,
              "variables": {"amount": 500, "seq": "fn-batch"},
              "businessKey": "fn-" + uuid.uuid4().hex},
             extra_assert=lambda r: r["data"]["instanceId"])
    inst_batch = d["data"]["instanceId"]
    time.sleep(1.0)
    d = full("查询 inst-batch tasks", "GET", base + f"/api/v1/instances/{inst_batch}/tasks",
             extra_assert=lambda r: len(r["data"]) == 2)
    batch_ids = [t["id"] for t in d["data"]]
    full("POST /tasks/batch-reject 批量驳回", "POST", base + "/api/v1/tasks/batch-reject",
         {"commandId": "fn-batch-reject-" + uuid.uuid4().hex[:8],
          "taskIds": batch_ids, "opinion": "batch reject"},
         extra_assert=lambda r: r["data"].get("action") == "REJECT"
         and r["data"].get("total") == 2 and r["data"].get("succeeded") == 2
         and [x["taskId"] for x in r["data"].get("results", [])] == batch_ids)

    # jump-to-node 与 withdraw（新实例）
    d = full("start 实例(jump/withdraw)", "POST", base + "/api/v1/instances/start",
             {"processDefId": sync_def_id, "definitionVersion": 1, "startedBy": 0,
              "variables": {"amount": 500, "seq": "fn3"},
              "businessKey": "fn-" + uuid.uuid4().hex},
             extra_assert=lambda r: r["data"]["instanceId"])
    inst3 = d["data"]["instanceId"]
    d = full("查询 inst3 tasks", "GET", base + f"/api/v1/instances/{inst3}/tasks")
    full("jump-to-node 跳转(a1→a3)", "POST", base + f"/api/v1/tasks/{d['data'][0]['id']}/jump-to-node",
         {"commandId": "fn-jump-" + uuid.uuid4().hex[:8], "targetNodeDefKey": "a3"}, extra_assert=lambda r: r["data"]["confirmed"])
    # withdraw 用独立实例（避免与 jump 同实例时序纠缠）
    d = full("start 实例(withdraw)", "POST", base + "/api/v1/instances/start",
             {"processDefId": sync_def_id, "definitionVersion": 1, "startedBy": 0,
              "variables": {"amount": 500, "seq": "fn4"},
              "businessKey": "fn-" + uuid.uuid4().hex},
             extra_assert=lambda r: r["data"]["instanceId"])
    inst4 = d["data"]["instanceId"]
    full("withdraw 撤回 inst4", "POST", base + f"/api/v1/instances/{inst4}/withdraw",
         {"commandId": "fn-withdraw-" + uuid.uuid4().hex[:8], }, extra_assert=lambda r: r["data"]["confirmed"])
    time.sleep(1.0)
    full("inst4 status 应为 CANCELED", "GET", base + f"/api/v1/instances/{inst4}/status",
         extra_assert=lambda r: r["data"]["status"] in ("CANCELED", "TERMINATED"))

    # ---------- ④ 待办 & 其它查询 ----------
    full("GET /tasks?assigneeId=0&status=0", "GET", base + "/api/v1/tasks?assigneeId=0&status=0&limit=50")
    full("GET /tasks(全量)", "GET", base + "/api/v1/tasks?limit=50")
    full("GET /instances/{id}/sub-processes", "GET", base + f"/api/v1/instances/{inst}/sub-processes")
    full("GET /instances/{id}/parent", "GET", base + f"/api/v1/instances/{inst}/parent")
    xs = full("GET /tasks/pending-feed", "GET", base + "/api/v1/tasks/pending-feed?limit=100")
    full("DELETE /tasks/pending-feed(清空)", "DELETE", base + "/api/v1/tasks/pending-feed")

    # ---------- ⑤ 异步流转（ASYNC）全流程 ----------
    d = full("start 实例(ASYNC)", "POST", base + "/api/v1/instances/start",
             {"processDefId": async_def, "definitionVersion": 1, "startedBy": 0,
              "variables": {"seq": "fn-async"},
              "businessKey": "fn-" + uuid.uuid4().hex}, timeout=60.0)
    ainst = d["data"]["instanceId"]
    # 等待异步驱动激活首个审批节点（建任务）
    got = False
    body = {}
    for _ in range(20):
        time.sleep(0.5)
        _, st, body = request("GET", base + f"/api/v1/instances/{ainst}/tasks")
        if st == 200 and body.get("data"):
            got = True
            break
    check("ASYNC 驱动激活首节点(建任务)", got, 0)
    if got:
        full("async approve 完成实例", "POST",
             base + f"/api/v1/tasks/{body['data'][0]['id']}/approve",
             {"commandId": f"fn-async-appr-{uuid.uuid4().hex[:6]}", "opinion": "ok"})
        time.sleep(1.5)
        full("ASYNC 实例最终 COMPLETED", "GET", base + f"/api/v1/instances/{ainst}/status",
             extra_assert=lambda r: r["data"]["status"] == "COMPLETED")
    full("GET /admin/activation-intents", "GET",
         base + "/api/v1/admin/activation-intents?instanceId=" + str(ainst),
         extra_assert=lambda r: isinstance(r["data"], list))
    # 不存在的 FAILED 意图重试应被明确拒绝（验证路由存在且校验生效，而非 5xx/路由缺失）
    ms, retry_status, retry_body = request(
        "POST", base + "/api/v1/admin/activation-intents/999999999/retry")
    check("POST /admin/activation-intents/{id}/retry(不存在→拒绝)",
          retry_status < 500 and retry_body.get("success") is False, ms,
          f"status={retry_status} body={retry_body}")

    # ---------- ⑥ 启用状态与定义删除 ----------
    # 删除只能针对从未创建过实例的版本：先部署一个未使用定义验证可删
    unused_deploy = full("deploy 未使用定义（供删除）", "POST", base + "/api/v1/definitions/deploy",
                         {"keyName": "fun-unused-" + uuid.uuid4().hex[:6], "name": "fn unused",
                          "definitionJson": SYNC_DEF}, extra_assert=lambda r: r["data"]["id"])
    unused_def = unused_deploy["data"]["id"]
    full("DELETE /definitions/{id}(删除未用定义)", "DELETE",
         base + f"/api/v1/definitions/{unused_def}", need_success=True)

    # 已创建过实例的版本删除必须被拒绝并给出明确提示
    ms, del_status, del_body = request("DELETE", base + f"/api/v1/definitions/{async_def}")
    check("DELETE /definitions/{id}(已创建实例→拒绝)",
          del_status == 409 and del_body.get("success") is False
          and "不能删除" in str(del_body.get("errorMessage", "")),
          ms, f"status={del_status} body={del_body}")

    # 启用状态控制：停用后不能发起，重新启用后可发起
    toggle_deploy = full("deploy 启停测试定义", "POST", base + "/api/v1/definitions/deploy",
                         {"keyName": "fun-toggle-" + uuid.uuid4().hex[:6], "name": "fn toggle",
                          "definitionJson": SYNC_DEF}, extra_assert=lambda r: r["data"]["id"])
    toggle_def = toggle_deploy["data"]["id"]
    full("POST /definitions/{id}/status(停用)", "POST",
         base + f"/api/v1/definitions/{toggle_def}/status", {"status": 0},
         extra_assert=lambda r: r["data"].get("status") == 0)
    ms, st_disabled, body_disabled = request("POST", base + "/api/v1/instances/start", {
        "processDefId": toggle_def, "definitionVersion": 1, "startedBy": 88, "variables": {},
        "businessKey": "fn-disabled-" + uuid.uuid4().hex})
    check("停用定义不能发起实例(WF-3205)",
          st_disabled == 409 and body_disabled.get("success") is False
          and body_disabled.get("errorCode") == "WF-3205",
          ms, f"status={st_disabled} body={body_disabled}")
    full("POST /definitions/{id}/status(启用)", "POST",
         base + f"/api/v1/definitions/{toggle_def}/status", {"status": 1},
         extra_assert=lambda r: r["data"].get("status") == 1)
    full("启用后重新发起实例", "POST", base + "/api/v1/instances/start", {
        "processDefId": toggle_def, "definitionVersion": 1, "startedBy": 88, "variables": {},
        "businessKey": "fn-enabled-" + uuid.uuid4().hex},
        extra_assert=lambda r: r["data"].get("instanceId"))
    ms, del2_status, del2_body = request("DELETE", base + f"/api/v1/definitions/{toggle_def}")
    check("DELETE /definitions/{id}(已发起实例→拒绝)",
          del2_status == 409 and del2_body.get("success") is False,
          ms, f"status={del2_status} body={del2_body}")

    # ---------- 汇总 ----------
    passed = sum(1 for _, ok, _ in _results if ok)
    total = len(_results)
    m = max(x[2] for x in _results) if _results else 0
    print(f"\n==== 功能完整性: {passed}/{total} PASS  maxLatency={m:.1f}ms ====")
    exit(0 if passed == total else 1)


if __name__ == "__main__":
    main()
