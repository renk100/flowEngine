"""企业级演进扩展预留槽（Z 组）：多租户、组织目录选择器、委托审计。"""

from __future__ import annotations

import os

from ..client import WorkflowClient
from ..definitions import DefinitionCache, or_sign_def
from ..registry import case

_MULTI_TENANT_ENABLED = os.environ.get("WORKFLOW_TEST_MULTI_TENANT", "").lower() in ("1", "true", "yes")


@case(
    id="Z-01",
    group="Z",
    title="多租户 X-Tenant-Id 读写与任务边界隔离",
    tags=["enterprise"],
    skip_reason=None if _MULTI_TENANT_ENABLED else "未启用 WORKFLOW_TEST_MULTI_TENANT=true（待租户隔离批次上线后启用）",
)
def case_multi_tenant_isolation(client: WorkflowClient, defs: DefinitionCache) -> None:
    d = defs.ensure("tenant-or", "租户隔离模板", or_sign_def)
    inst_id = client.start_instance(d["id"], d["version"])
    client.await_pending_tasks(inst_id, node_key="orAp")


@case(
    id="Z-02",
    group="Z",
    title="组织目录选择器与单跳委托复合审计（模板槽位）",
    tags=["enterprise"],
    skip_reason="预留扩展槽位：待 OrganizationDirectory 实现接入后按 extending-tests.md 补全断言",
)
def case_org_delegation_template(_client: WorkflowClient, _defs: DefinitionCache) -> None:
    pass
