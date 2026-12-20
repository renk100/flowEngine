"""用例自动发现与过滤注册表。

任意 *.py 文件只要放入 scripts/test_suite/cases/ 并使用 @case(...) 装饰函数，
即会在启动时自动注册，无需修改 runner 或任何中心清单。
"""

from __future__ import annotations

import importlib
import pkgutil
from dataclasses import dataclass, field
from typing import Callable, Iterable, Optional

CaseFn = Callable[..., None]


@dataclass(frozen=True)
class CaseSpec:
    id: str
    group: str
    title: str
    fn: CaseFn
    tags: tuple[str, ...] = field(default_factory=tuple)
    description: str = ""
    slow: bool = False
    skip_reason: Optional[str] = None
    module: str = ""


_REGISTRY: dict[str, CaseSpec] = {}


def clear_registry() -> None:
    """清空全局注册表（供框架单元测试使用）。"""
    _REGISTRY.clear()


def get_registered_cases() -> list[CaseSpec]:
    """按 ID 排序返回当前已注册用例。"""
    return sorted(_REGISTRY.values(), key=lambda c: (c.group, c.id))


def case(
    *,
    id: str,
    group: str,
    title: str,
    tags: Iterable[str] = (),
    description: str = "",
    slow: bool = False,
    skip_reason: Optional[str] = None,
) -> Callable[[CaseFn], CaseFn]:
    """装饰器：将函数注册为端到端测试用例。"""
    norm_id = id.strip().upper()
    norm_group = group.strip().upper()
    norm_tags = tuple(sorted({t.strip().lower() for t in tags if t.strip()}))

    def _decorator(fn: CaseFn) -> CaseFn:
        if norm_id in _REGISTRY:
            existing = _REGISTRY[norm_id]
            raise ValueError(
                f"重复的用例 ID={norm_id}：{existing.module}.{existing.fn.__name__} vs {fn.__module__}.{fn.__name__}"
            )
        _REGISTRY[norm_id] = CaseSpec(
            id=norm_id,
            group=norm_group,
            title=title,
            fn=fn,
            tags=norm_tags,
            description=description,
            slow=slow,
            skip_reason=skip_reason,
            module=fn.__module__,
        )
        return fn

    return _decorator


def discover_cases(package_name: str = "test_suite.cases") -> list[CaseSpec]:
    """动态导入 cases 包下所有模块，触发 @case 注册并返回全部用例。"""
    pkg = importlib.import_module(package_name)
    pkg_path = getattr(pkg, "__path__", None)
    if pkg_path:
        for mod_info in sorted(pkgutil.iter_modules(pkg_path), key=lambda m: m.name):
            if mod_info.name.startswith("_"):
                continue
            importlib.import_module(f"{package_name}.{mod_info.name}")
    return get_registered_cases()


def filter_cases(
    cases: Iterable[CaseSpec],
    *,
    groups: Optional[Iterable[str]] = None,
    tags: Optional[Iterable[str]] = None,
    case_ids: Optional[Iterable[str]] = None,
    exclude_slow: bool = False,
) -> list[CaseSpec]:
    """按组、标签、ID、慢用例条件过滤。"""
    group_set = {g.strip().upper() for g in (groups or ()) if g.strip()}
    tag_set = {t.strip().lower() for t in (tags or ()) if t.strip()}
    id_set = {i.strip().upper() for i in (case_ids or ()) if i.strip()}

    selected: list[CaseSpec] = []
    for spec in cases:
        if group_set and spec.group not in group_set:
            continue
        if id_set and spec.id not in id_set:
            continue
        if tag_set and not (tag_set & set(spec.tags)):
            continue
        if exclude_slow and spec.slow:
            continue
        selected.append(spec)
    return selected
