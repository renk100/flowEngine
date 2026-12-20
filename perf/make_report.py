#!/usr/bin/env python3
"""从 results/ 目录的 JSON 结果生成 Markdown 压测报告。"""
import glob
import json
import os
import time

RESULT_DIR = os.path.join(os.path.dirname(__file__), "results")

def load_latest(prefix):
    files = sorted(glob.glob(os.path.join(RESULT_DIR, f"{prefix}-*.json")))
    if not files: return {}
    with open(files[-1]) as f: return json.load(f)

def merge_baseline(files):
    """合并多个 baseline JSON，取每个 op 的最新非错误结果。"""
    merged = {}
    for f in sorted(files):
        with open(f) as fh: d = json.load(fh)
        for k, v in d.items():
            if k.startswith("_") or k == "meta": continue
            if isinstance(v, dict) and v.get("fired", 0) > 0:
                merged[k] = v
    return merged

def main():
    baselines = merge_baseline(sorted(glob.glob(os.path.join(RESULT_DIR, "baseline-*.json"))))
    reads = merge_baseline(sorted(glob.glob(os.path.join(RESULT_DIR, "reads-*.json"))))
    scen_file = sorted(glob.glob(os.path.join(RESULT_DIR, "flow-scenarios-*.json")))
    scenarios = {}
    if scen_file:
        with open(scen_file[-1]) as f: scenarios = json.load(f)
    lines = ["# flowEngine 性能压测报告", "",
             f"> 生成时间: {time.strftime('%Y-%m-%d %H:%M:%S')}", "",
             "## 1. 测试环境", "",
             "| 项 | 值 |", "|---|---|",
             "| 服务器 | macOS (Apple Silicon), JDK 27, 32 Worker × 4096 分片 |",
             "| 数据库 | MySQL/MariaDB（地址见运行环境） |",
             "| Redis | 6379（地址见运行环境） |",
             "| WAL | 本地 /tmp/wal-perf (4 通道) |",
             "| 引擎版本 | workflow-engine 0.1.0-SNAPSHOT (当前代码) |",
             "| 压测客户端 | Python 3.12, http.client keep-alive |", ""]
    lines.append("## 2. 写接口基线（1500 任务，100 并发，突发）")
    lines.append("")
    lines.append("| 接口 | TPS | P50(ms) | P95 | P99 | Max | 成功率 | 错误 |")
    lines.append("|---|---|---|---|---|---|---|---|")
    for op in ["start", "approve", "reject", "transfer", "add-sign", "jump-to-node", "reject-to-node", "withdraw"]:
        d = baselines.get(op)
        if d:
            lines.append(f"| {op} | {d.get('tps','?')} | {d.get('p50','?')} | {d.get('p95','?')} | {d.get('p99','?')} | {d.get('max','?')} | {d.get('ok_ratio','?')}% | {json.dumps(d.get('errors',{}))} |")
        else:
            lines.append(f"| {op} | — | — | — | — | — | — | 未测/失败 |")
    lines.append("")
    lines.append("## 3. 读接口基线（100 并发，15s 持续）")
    lines.append("")
    lines.append("| 接口 | QPS | P50(ms) | P95 | P99 | 成功率 |")
    lines.append("|---|---|---|---|---|---|")
    for op in ["q-status", "q-detail", "q-current-nodes", "q-variables", "q-records",
               "q-tasks", "q-pending-feed", "q-tasks-by-assignee", "q-def-instances"]:
        d = reads.get(op)
        if d:
            lines.append(f"| {op} | {d.get('tps','?')} | {d.get('p50','?')} | {d.get('p95','?')} | {d.get('p99','?')} | {d.get('ok_ratio','?')}% |")
        else:
            lines.append(f"| {op} | — | — | — | — | 未测 |")
    lines.append("")
    lines.append("## 4. 流程形状端到端（多节点多人，驱动到完成）")
    lines.append("")
    lines.append("| 场景 | 实例 | 总approve | 成功approve | 完成实例 | 一致性 | approve TPS | 端到端实例/s | 死信 |")
    lines.append("|---|---|---|---|---|---|---|---|---|")
    for name in ["serial", "long8", "parallel3", "exclusive", "inclusive", "countersign3",
                 "orsign3", "percentage4", "subprocess"]:
        d = scenarios.get(name)
        if d and "error" not in d:
            c = d.get("consistency", {})
            lines.append(f"| {name} | {d.get('instances_started',0)} | {d.get('approves_fired',0)} | {d.get('approves_ok',0)} | {c.get('instances_completed',0)}/{d.get('instances_expected',0)} | {'✓' if c.get('consistent') else '✗'} | {d.get('approve_tps',0)} | {d.get('e2e_instances_tps',0)} | {c.get('dead_letter',0)} |")
        elif d:
            lines.append(f"| {name} | — | — | — | — | — | — | — | {d.get('error','')[:60]} |")
    lines.append("")
    lines.append("## 5. 定义部署")
    lines.append("")
    d = baselines.get("definitions-deploy")
    if d:
        lines.append(f"- 顺序 TPS: {d.get('tps_seq','?')} / 并发 TPS: {d.get('tps','?')}")
    lines.append("")
    lines.append("## 6. 资源消耗")
    lines.append("")
    lines.append("各场景的资源采样数据见 results/ 目录 JSON 的 resources 字段。")
    lines.append("")
    lines.append("## 7. 结论")
    lines.append("")
    lines.append("见 README §12 与 §14。")
    report_path = os.path.join(RESULT_DIR, "REPORT.md")
    with open(report_path, "w") as f: f.write("\n".join(lines))
    print("报告 ->", report_path)
    print("\n".join(lines))

if __name__ == "__main__":
    main()
