"""flowEngine 插件化高性能端到端测试套件（零第三方依赖，仅使用 Python 标准库）。"""

from .client import ApiResult, WorkflowAssertionError, WorkflowClient
from .definitions import DefinitionCache
from .registry import CaseSpec, case, clear_registry, discover_cases, filter_cases, get_registered_cases
from .runner import CaseResult, RunSummary, run_cases, write_json_report, write_markdown_report

__all__ = [
    "ApiResult",
    "CaseResult",
    "CaseSpec",
    "DefinitionCache",
    "RunSummary",
    "WorkflowAssertionError",
    "WorkflowClient",
    "case",
    "clear_registry",
    "discover_cases",
    "filter_cases",
    "get_registered_cases",
    "run_cases",
    "write_json_report",
    "write_markdown_report",
]
