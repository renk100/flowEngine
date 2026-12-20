"""test_suite 框架离线自测（不依赖外部服务与监听端口）。"""

from __future__ import annotations

import http.client
import json
import sys
import tempfile
import threading
import unittest
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parents[2]
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

from test_suite.client import WorkflowAssertionError, WorkflowClient  # noqa: E402
from test_suite.definitions import DefinitionCache, feel_gateway_def  # noqa: E402
from test_suite.registry import (  # noqa: E402
    CaseSpec,
    discover_cases,
    filter_cases,
)
from test_suite.runner import run_cases, write_json_report, write_markdown_report  # noqa: E402


class _FakeResponse:
    def __init__(self, status: int, body: dict) -> None:
        self.status = status
        self._raw = json.dumps(body, ensure_ascii=False).encode("utf-8")

    def read(self) -> bytes:
        return self._raw


class _FakeConn:
    """模拟 Keep-Alive HTTPConnection，支持首次断连重连测试。"""

    def __init__(self, router, fail_once: bool = False) -> None:
        self._router = router
        self._fail_once = fail_once
        self._last_resp: _FakeResponse | None = None
        self.closed = False

    def request(self, method: str, path: str, body=None, headers=None) -> None:
        if self._fail_once:
            self._fail_once = False
            raise http.client.RemoteDisconnected("simulated keep-alive drop")
        payload = json.loads(body.decode("utf-8")) if body else None
        status, resp_body = self._router(method, path, payload, headers or {})
        self._last_resp = _FakeResponse(status, resp_body)

    def getresponse(self) -> _FakeResponse:
        assert self._last_resp is not None
        return self._last_resp

    def close(self) -> None:
        self.closed = True


class TestFramework(unittest.TestCase):
    def test_discover_and_filter_cases(self) -> None:
        cases = discover_cases()
        ids = {c.id for c in cases}
        self.assertGreaterEqual(len(cases), 20)
        for expected in ("U-01", "A-01", "R-02", "R-03", "D-01", "D-05", "F-02", "F-05", "G-02", "M-01", "M-02", "M-03", "Z-01"):
            self.assertIn(expected, ids)

        m_cases = filter_cases(cases, groups=["M"])
        self.assertTrue(m_cases and all(c.group == "M" for c in m_cases))

        recall_cases = filter_cases(cases, tags=["recall"])
        self.assertIn("R-03", {c.id for c in recall_cases})
        self.assertIn("M-03", {c.id for c in recall_cases})

    def test_client_headers_reconnect_and_errors(self) -> None:
        seen_headers: list[dict] = []
        created_conns = 0

        def router(method, path, payload, headers):
            seen_headers.append(dict(headers))
            if path == "/api/v1/instances/999/graph-preview":
                return 404, {"success": False, "errorCode": "WF-1404", "errorMessage": "not found"}
            if path.endswith("/recall"):
                self.assertIn("reason", payload)
                return 200, {"success": True, "data": {"recalled": True, "instanceId": 1, "nodeId": 2}}
            return 200, {"success": True, "data": {"ok": True}}

        def factory(_scheme, _netloc, _timeout):
            nonlocal created_conns
            created_conns += 1
            return _FakeConn(router, fail_once=(created_conns == 1))

        client = WorkflowClient(
            "http://stub.local:8080",
            operator_id=88,
            tenant_id="tenant-a",
            connection_factory=factory,
        )
        try:
            # 首次连接断开后自动重连并成功
            data = client.assert_ok(client.request("GET", "/api/v1/definitions"))
            self.assertEqual(data, {"ok": True})
            self.assertEqual(created_conns, 2)
            self.assertEqual(seen_headers[-1]["X-Operator-Id"], "88")
            self.assertEqual(seen_headers[-1]["X-Tenant-Id"], "tenant-a")

            # recall 使用 reason 字段和显式 operatorId
            client.recall(123, operator_id=101, reason="测试撤回")
            self.assertEqual(seen_headers[-1]["X-Operator-Id"], "101")

            # 404 断言
            res404 = client.get_graph_preview_raw(999)
            client.assert_error_code(res404, "WF-1404", expected_status=404)
            with self.assertRaises(WorkflowAssertionError):
                client.assert_error_code(res404, "WF-3204")
        finally:
            client.close()

    def test_definition_cache_single_deploy_under_concurrency(self) -> None:
        deploy_calls = 0
        lock = threading.Lock()

        def router(method, path, payload, _headers):
            nonlocal deploy_calls
            if method == "POST" and path == "/api/v1/definitions/deploy":
                with lock:
                    deploy_calls += 1
                    cur = deploy_calls
                return 200, {"success": True, "data": {"id": 1000 + cur, "version": 1, "keyName": payload["keyName"]}}
            return 200, {"success": True, "data": {}}

        client = WorkflowClient("http://stub.local:8080", connection_factory=lambda *_: _FakeConn(router))
        defs = DefinitionCache(client, run_id="testrun")
        results = []

        def worker():
            results.append(defs.ensure("feel-gw", "FEEL 模板", feel_gateway_def))

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(deploy_calls, 1)
        self.assertTrue(all(r["id"] == 1001 for r in results))
        client.close()

    def test_parallel_runner_and_reports(self) -> None:
        client = WorkflowClient(
            "http://stub.local:8080",
            connection_factory=lambda *_: _FakeConn(lambda *_: (200, {"success": True, "data": {}})),
        )
        specs = [
            CaseSpec(id="T-01", group="T", title="pass", fn=lambda c, d: c.request("GET", "/ok"), tags=("smoke",)),
            CaseSpec(id="T-02", group="T", title="skip", fn=lambda c, d: None, skip_reason="manual"),
            CaseSpec(id="T-03", group="T", title="fail", fn=lambda c, d: (_ for _ in ()).throw(WorkflowAssertionError("boom"))),
        ]
        summary = run_cases(specs, client, workers=3, print_progress=False)
        self.assertEqual(summary.total, 3)
        self.assertEqual(summary.passed, 1)
        self.assertEqual(summary.skipped, 1)
        self.assertEqual(summary.failed, 1)
        self.assertEqual(summary.http_requests, 1)

        with tempfile.TemporaryDirectory() as tmp:
            jp = write_json_report(summary, Path(tmp) / "report.json")
            mp = write_markdown_report(summary, Path(tmp) / "report.md")
            self.assertEqual(json.loads(jp.read_text(encoding="utf-8"))["passed"], 1)
            self.assertIn("T-03", mp.read_text(encoding="utf-8"))
        client.close()

    def test_await_until_backoff(self) -> None:
        counter = {"n": 0}

        def check():
            counter["n"] += 1
            return "done" if counter["n"] >= 3 else None

        self.assertEqual(WorkflowClient.await_until(check, timeout=2.0, initial_interval=0.005, max_interval=0.02), "done")
        with self.assertRaises(WorkflowAssertionError):
            WorkflowClient.await_until(lambda: False, timeout=0.05, initial_interval=0.01, desc="never")


if __name__ == "__main__":
    unittest.main()
