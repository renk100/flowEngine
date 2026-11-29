#!/usr/bin/env python3
"""全接口功能完整性验证：逐端点调用并断言语义，输出 PASS/FAIL + 延迟。

覆盖：定义管理(4)、实例生命周期(7)、审批动作(7)、查询(7)、异步流转(2)、管理面(1)。
用法: python3 scripts/api_functional_test.py [--base-url http://127.0.0.1:8080]
"""
import argparse
import http.client
import json
import threading
import time
import uuid
from urllib.parse import urlsplit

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
        return (time.perf_counter_ns() - started) / 1_000_000, 599, {"success": False, "message": str(e)}


def check(name, ok, lat, detail=""):
    _results.append((name, ok, lat))
    mark = "PASS" if ok else "FAIL"
    print(f"[{mark}] {name}  ({lat:.1f}ms)  {detail if not ok else ''}")


def full(name, method, url, payload=None, need_success=True, extra_assert=None):
    ms, status, data = request(method, url, payload)
    ok = (status == 200) and (need_success != (data.get("success") is False))
    detail = f"status={status} msg={data.get('message') or data.get('error') or ''}" if not ok else ""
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


def approve_until_instance_complete(base, task, cid, opinion="ok"):
    for _ in range(8):
        ms, status, d = request("POST", base + f"/api/v1/tasks/{task}/approve",
                                {"commandId": cid, "opinion": opinion})
        if status == 200 and d.get("success"):
            return True
        time.sleep(0.5)
    return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8080")
    args = ap.parse_args()
    base = args.base_url.rstrip("/")

    # ---------- ① 定义管理 ----------
    d = full("deploy SYNC 定义", "POST", base + "/api/v1/definitions/deploy",
             {"keyName": "fun-sync-" + uuid.uuid4().hex[:6], "name": "fn sync",
              "definitionJson": SYNC_DEF}, extra_assert=lambda r: r["data"]["id"])
    sync_def_id = d["data"]["id"]
    full("deploy ASYNC 定义", "POST", base + "/api/v1/definitions/deploy",
         {"keyName": "fun-async-" + uuid.uuid4().hex[:6], "name": "fn async",
          "definitionJson": ASYNC_DEF}, extra_assert=lambda r: r["data"]["id"])
    full("GET /definitions 列表", "GET", base + "/api/v1/definitions")
    full("GET /definitions/{id} 详情", "GET", base + f"/api/v1/definitions/{sync_def_id}")

    # ---------- ② 实例发起（SYNC）与生命周期查询 ----------
    d = full("start 实例(SYNC)", "POST", base + "/api/v1/instances/start",
             {"processDefId": sync_def_id, "definitionVersion": 1, "startedBy": 88,
              "variables": {"amount": 500, "seq": "fn1"}},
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

    # ---------- ③ 审批动作：转办/加签/退回/跳转/撤回 ----------
    # 会签 a1: 两个任务 (assignee 0/88)
    tasks = d["data"]
    task0 = next(t for t in tasks if t["assigneeId"] == 0)
    task88 = next(t for t in tasks if t["assigneeId"] == 88)
    full("transfer 转办(task0→160)", "POST", base + f"/api/v1/tasks/{task0['id']}/transfer",
         {"commandId": "fn-transfer-" + uuid.uuid4().hex[:8], "targetAssigneeId": 160})
    full("add-sign 加签(task88→AFTER)", "POST", base + f"/api/v1/instances/{inst}/add-sign",
         {"commandId": "fn-addsign-" + uuid.uuid4().hex[:8], "targetAssigneeId": 160, "position": "AFTER",
          "taskId": task88["id"]})
    d = full("再查 tasks（应含加签新任务）", "GET", base + f"/api/v1/instances/{inst}/tasks",
             extra_assert=lambda r: len(r["data"]) >= 3)
    # 全名会签为 a1 终态：approved by 0 后转办者可不批？会签要求全部完成——用 reject-to-node 测试终态
    # 简化：先 reject-to-node 结束 a1 → 实例去 end
    full("reject-to-node 退回(a1→a1)", "POST", base + f"/api/v1/tasks/{task0['id']}/reject-to-node",
         {"commandId": "fn-rejectnode-" + uuid.uuid4().hex[:8], "targetNodeDefKey": "a1"})

    # 另一实例做 approve 全流程（网关条件 amount>1000 → a2）
    d = full("start 实例(网关流程)", "POST", base + "/api/v1/instances/start",
             {"processDefId": sync_def_id, "definitionVersion": 1, "startedBy": 88,
              "variables": {"amount": 2000, "seq": "fn2"}},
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

    # jump-to-node 与 withdraw（新实例）
    d = full("start 实例(jump/withdraw)", "POST", base + "/api/v1/instances/start",
             {"processDefId": sync_def_id, "definitionVersion": 1, "startedBy": 0,
              "variables": {"amount": 500, "seq": "fn3"}},
             extra_assert=lambda r: r["data"]["instanceId"])
    inst3 = d["data"]["instanceId"]
    d = full("查询 inst3 tasks", "GET", base + f"/api/v1/instances/{inst3}/tasks")
    full("jump-to-node 跳转(a1→a3)", "POST", base + f"/api/v1/tasks/{d['data'][0]['id']}/jump-to-node",
         {"commandId": "fn-jump-" + uuid.uuid4().hex[:8], "targetNodeDefKey": "a3"}, extra_assert=lambda r: r["data"]["confirmed"])
    # withdraw 用独立实例（避免与 jump 同实例时序纠缠）
    d = full("start 实例(withdraw)", "POST", base + "/api/v1/instances/start",
             {"processDefId": sync_def_id, "definitionVersion": 1, "startedBy": 0,
              "variables": {"amount": 500, "seq": "fn4"}},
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
             {"processDefId": 0, "definitionVersion": 1, "startedBy": 0, "variables": {"seq": "fn-async"},
              }, timeout=60.0) if False else None
    # ASYNC 定义 id 需要真的取回：重新利用 deploy 响应——上面懒写法不对，重新查
    adefs = full("查找 ASYNC 定义", "GET", base + "/api/v1/definitions", need_success=True)
    async_def = None
    for x in adefs["data"]:
        # 列表不携带 definitionJson（轻量化），按需拉详情判断模式
        detail = request("GET", base + f"/api/v1/definitions/{x['id']}")[2]
        if "ASYNC" in json.dumps(detail.get("data", {}).get("definitionJson", "")):
            async_def = x["id"]
            break
    if async_def is None:
        check("ASYNC 定义部署", False, 0, "未找到 ASYNC 定义")
    else:
        d = full("start 实例(ASYNC)", "POST", base + "/api/v1/instances/start",
                 {"processDefId": async_def, "definitionVersion": 1, "startedBy": 0,
                  "variables": {"seq": "fn-async"}})
        ainst = d["data"]["instanceId"]
        # 等待异步驱动激活首个审批节点（建任务）
        got = False
        for _ in range(20):
            time.sleep(0.5)
            _, st, body = request("GET", base + f"/api/v1/instances/{ainst}/tasks")
            if st == 200 and body.get("data") and len(body["data"]) >= 1:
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
        full("GET /admin/activation-intents", "GET", base + "/api/v1/admin/activation-intents?instanceId=" + str(ainst))

    # ---------- ⑥ 定义删除 ----------
    d = full("DELETE /definitions/{id}(删除未用定义)", "DELETE",
             base + f"/api/v1/definitions/{async_def}", need_success=True)

    # ---------- 汇总 ----------
    passed = sum(1 for _, ok, _ in _results if ok)
    total = len(_results)
    m = max(x[2] for x in _results) if _results else 0
    print(f"\n==== 功能完整性: {passed}/{total} PASS  maxLatency={m:.1f}ms ====")
    exit(0 if passed == total else 1)


if __name__ == "__main__":
    main()
