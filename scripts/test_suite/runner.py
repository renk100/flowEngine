"""并发执行器、CLI 参数解析与 JSON/Markdown 报告输出。"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import sys
import threading
import time
import traceback
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, Sequence

from .client import WorkflowClient
from .definitions import DefinitionCache
from .registry import CaseSpec, discover_cases, filter_cases


@dataclass
class CaseResult:
    id: str
    group: str
    title: str
    status: str  # PASS | FAIL | SKIP
    duration_ms: float
    tags: list[str]
    error: str = ""
    traceback: str = ""


@dataclass
class RunSummary:
    base_url: str
    workers: int
    total: int
    passed: int
    failed: int
    skipped: int
    duration_ms: float
    http_requests: int
    started_at: str
    results: list[CaseResult]


def _run_one(spec: CaseSpec, client: WorkflowClient, defs: DefinitionCache) -> CaseResult:
    if spec.skip_reason:
        return CaseResult(
            id=spec.id,
            group=spec.group,
            title=spec.title,
            status="SKIP",
            duration_ms=0.0,
            tags=list(spec.tags),
            error=spec.skip_reason,
        )
    started = time.perf_counter_ns()
    try:
        spec.fn(client, defs)
        dur = (time.perf_counter_ns() - started) / 1_000_000
        return CaseResult(
            id=spec.id,
            group=spec.group,
            title=spec.title,
            status="PASS",
            duration_ms=dur,
            tags=list(spec.tags),
        )
    except Exception as exc:
        dur = (time.perf_counter_ns() - started) / 1_000_000
        return CaseResult(
            id=spec.id,
            group=spec.group,
            title=spec.title,
            status="FAIL",
            duration_ms=dur,
            tags=list(spec.tags),
            error=f"{type(exc).__name__}: {exc}",
            traceback=traceback.format_exc(),
        )


def _use_color() -> bool:
    return sys.stdout.isatty() and os.environ.get("NO_COLOR") is None


def _badge(status: str) -> str:
    if not _use_color():
        return f"[{status:4s}]"
    colors = {"PASS": "\033[32m", "FAIL": "\033[31m", "SKIP": "\033[33m"}
    return f"{colors.get(status, '')}[{status:4s}]\033[0m"


def run_cases(
    cases: Sequence[CaseSpec],
    client: WorkflowClient,
    *,
    defs: Optional[DefinitionCache] = None,
    workers: int = 1,
    stop_on_fail: bool = False,
    print_progress: bool = True,
) -> RunSummary:
    """执行用例列表（支持 --workers N 并发与 --stop-on-fail），返回汇总对象。"""
    cache = defs or DefinitionCache(client)
    start_req = client.request_count
    started_at = datetime.now(timezone.utc).isoformat()
    t0 = time.perf_counter_ns()
    results: list[CaseResult] = []
    abort_event = threading.Event()

    def _task(spec: CaseSpec) -> CaseResult:
        if abort_event.is_set():
            return CaseResult(
                id=spec.id,
                group=spec.group,
                title=spec.title,
                status="SKIP",
                duration_ms=0.0,
                tags=list(spec.tags),
                error="因前置用例失败跳过（--stop-on-fail）",
            )
        res = _run_one(spec, client, cache)
        if res.status == "FAIL" and stop_on_fail:
            abort_event.set()
        if print_progress:
            suffix = f"  {res.error}" if res.status != "PASS" and res.error else ""
            print(f"{_badge(res.status)} {res.id:<6s} {res.title}  ({res.duration_ms:.1f}ms){suffix}", flush=True)
        return res

    if workers <= 1 or len(cases) <= 1:
        for spec in cases:
            results.append(_task(spec))
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers, thread_name_prefix="suite") as pool:
            futures = [pool.submit(_task, spec) for spec in cases]
            for fut in concurrent.futures.as_completed(futures):
                results.append(fut.result())
        results.sort(key=lambda r: (r.group, r.id))

    total_ms = (time.perf_counter_ns() - t0) / 1_000_000
    passed = sum(1 for r in results if r.status == "PASS")
    failed = sum(1 for r in results if r.status == "FAIL")
    skipped = sum(1 for r in results if r.status == "SKIP")
    return RunSummary(
        base_url=client.base_url,
        workers=max(1, workers),
        total=len(results),
        passed=passed,
        failed=failed,
        skipped=skipped,
        duration_ms=total_ms,
        http_requests=max(0, client.request_count - start_req),
        started_at=started_at,
        results=results,
    )


def write_json_report(summary: RunSummary, path: str | Path) -> Path:
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(asdict(summary), ensure_ascii=False, indent=2), encoding="utf-8")
    return out


def write_markdown_report(summary: RunSummary, path: str | Path) -> Path:
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        "# flowEngine 端到端测试套件报告",
        "",
        f"- 目标服务：`{summary.base_url}`",
        f"- 执行时间：`{summary.started_at}`",
        f"- 并发度：`{summary.workers}`",
        f"- 统计：总计 **{summary.total}** | 通过 **{summary.passed}** | 失败 **{summary.failed}** | 跳过 **{summary.skipped}**",
        f"- 耗时：`{summary.duration_ms:.1f}ms` | HTTP 请求数：`{summary.http_requests}`",
        "",
        "| ID | 组 | 标题 | 状态 | 耗时(ms) | 标签 | 说明 |",
        "|---|---|---|---|---:|---|---|",
    ]
    for r in summary.results:
        tags_txt = ", ".join(r.tags)
        note = r.error.replace("\n", " ").replace("|", "\\|")
        lines.append(
            f"| {r.id} | {r.group} | {r.title} | {r.status} | {r.duration_ms:.1f} | {tags_txt} | {note} |"
        )
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out


def _split_csv(values: Optional[list[str]]) -> list[str]:
    out: list[str] = []
    for raw in values or []:
        out.extend(part.strip() for part in raw.split(",") if part.strip())
    return out


def _print_case_list(cases: Sequence[CaseSpec]) -> None:
    print(f"已注册用例数：{len(cases)}")
    print(f"{'ID':<7s} {'组':<4s} {'标签':<28s} {'慢':<3s} 标题")
    print("-" * 88)
    for c in cases:
        tags = ",".join(c.tags)[:27]
        slow_mark = "Y" if c.slow else "-"
        skip_mark = f" [SKIP: {c.skip_reason}]" if c.skip_reason else ""
        print(f"{c.id:<7s} {c.group:<4s} {tags:<28s} {slow_mark:<3s} {c.title}{skip_mark}")


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="run_suite.py",
        description="flowEngine 插件化高性能端到端测试套件（支持自动发现、过滤、并发与报告导出）",
    )
    ap.add_argument("--base-url", default=None, help="目标服务地址（默认 WORKFLOW_BASE_URL 或 http://127.0.0.1:8080）")
    ap.add_argument("--operator-id", type=int, default=88, help="默认 X-Operator-Id（默认 88）")
    ap.add_argument("--tenant-id", default=None, help="可选 X-Tenant-Id 请求头（多租户预留）")
    ap.add_argument("--group", action="append", help="按组过滤（逗号分隔或多次传入，如 --group M,R）")
    ap.add_argument("--tag", action="append", help="按标签过滤（任意匹配，如 --tag recall,composite）")
    ap.add_argument("--case", action="append", dest="case_ids", help="按用例 ID 过滤（如 --case M-01,R-03）")
    ap.add_argument("--exclude-slow", action="store_true", help="跳过标记 slow=True 的用例")
    ap.add_argument("--workers", type=int, default=1, help="并行线程数（默认 1；用例间独立且共享长连接池/定义缓存）")
    ap.add_argument("--timeout", type=float, default=30.0, help="单次 HTTP 超时秒数（默认 30）")
    ap.add_argument("--stop-on-fail", action="store_true", help="遇到首个失败用例后跳过剩余用例")
    ap.add_argument("--list", action="store_true", help="仅列出匹配到的用例（不访问服务）")
    ap.add_argument("--dry-run", action="store_true", help="模拟调度列出执行计划，不发起 HTTP 请求")
    ap.add_argument("--report-json", default=None, help="导出 JSON 报告路径")
    ap.add_argument("--report-md", default=None, help="导出 Markdown 报告路径")
    return ap


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    all_cases = discover_cases()
    selected = filter_cases(
        all_cases,
        groups=_split_csv(args.group),
        tags=_split_csv(args.tag),
        case_ids=_split_csv(args.case_ids),
        exclude_slow=args.exclude_slow,
    )

    if args.list or args.dry_run:
        _print_case_list(selected)
        return 0

    if not selected:
        print("未匹配到任何用例，请检查 --group / --tag / --case 条件。")
        return 1

    client = WorkflowClient(
        base_url=args.base_url,
        operator_id=args.operator_id,
        tenant_id=args.tenant_id,
        timeout=args.timeout,
    )
    try:
        print(f"启动测试套件：base={client.base_url} cases={len(selected)} workers={max(1, args.workers)}")
        summary = run_cases(
            selected,
            client,
            workers=max(1, args.workers),
            stop_on_fail=args.stop_on_fail,
        )
    finally:
        client.close()

    print("-" * 88)
    print(
        f"汇总：total={summary.total} pass={summary.passed} fail={summary.failed} "
        f"skip={summary.skipped} time={summary.duration_ms:.1f}ms requests={summary.http_requests}"
    )
    if args.report_json:
        p = write_json_report(summary, args.report_json)
        print(f"JSON 报告已写入：{p}")
    if args.report_md:
        p = write_markdown_report(summary, args.report_md)
        print(f"Markdown 报告已写入：{p}")
    return 0 if summary.failed == 0 else 1
