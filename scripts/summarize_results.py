#!/usr/bin/env python3
"""Aggregate per-job result.json files into a unified cross-version Markdown report."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any


def version_sort_key(item: dict[str, Any]) -> tuple[tuple[int, ...], str]:
    ver = item.get("redis_version_actual") or item.get("redis_image") or ""
    nums = tuple(int(x) for x in re.findall(r"\d+", ver)[:3])
    return (nums or (999,), item.get("slb_mode", ""))


def fmt_view(cluster_state: str | None, flags: list[str] | None) -> str:
    st = cluster_state or "?"
    fl = ",".join(flags or [])
    return f"`{st}` / `{fl or '-'}`"


def fmt_bool(val: Any, true_txt: str = "YES", false_txt: str = "NO") -> str:
    if val is None:
        return "-"
    return true_txt if val else false_txt


def load_reports(input_dir: Path) -> list[dict[str, Any]]:
    reports: list[dict[str, Any]] = []
    for path in sorted(input_dir.rglob("result.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            reports.append(data)
        except Exception as exc:  # noqa: BLE001
            print(f"WARN: failed to parse {path}: {exc}", file=sys.stderr)
    reports.sort(key=version_sort_key)
    return reports


def build_markdown(reports: list[dict[str, Any]]) -> str:
    slb_reports = [r for r in reports if r.get("slb_mode") in ("drop", "rst")]
    ctrl_reports = [r for r in reports if r.get("slb_mode") in ("hairpin_ok", "direct_ip")]

    lines: list[str] = [
        "# Redis Cluster SLB 无环回跨版本复现汇总报告",
        "",
        f"共收集 `{len(reports)}` 份任务结果（SLB 无环回测试 `{len(slb_reports)}` 份，对照组 `{len(ctrl_reports)}` 份）。",
        "",
    ]

    # Cross-version diff detector per slb_mode
    lines.append("## 1. 跨版本（7.x vs 8.x）行为一致性检查")
    lines.append("")
    if not slb_reports:
        lines.append("_暂无 SLB 无环回测试结果。_")
    else:
        for mode in ("drop", "rst"):
            subset = [r for r in slb_reports if r.get("slb_mode") == mode]
            if not subset:
                continue
            signatures: dict[str, list[str]] = {}
            for r in subset:
                sc = r.get("scenarios", {})
                s2 = sc.get("S2", {}).get("summary", {})
                s3 = sc.get("S3", {}).get("summary", {})
                s4 = sc.get("S4", {}).get("summary", {})
                s5 = sc.get("S5", {}).get("summary", {})
                s6 = sc.get("S6", {}).get("summary", {})
                sig = json.dumps(
                    {
                        "S2_failover": s2.get("failover_succeeded"),
                        "S3_failover": s3.get("failover_succeeded"),
                        "S3b_6386_state": s3.get("phase_b_6386_cluster_state"),
                        "S3b_6386_sees_fail": s3.get("phase_b_6386_sees_6385_fail"),
                        "S3c_6386_state": s3.get("phase_c_6386_cluster_state"),
                        "S3c_6386_sees_fail": s3.get("phase_c_6386_sees_6385_fail"),
                        "S4a_6386_state": s4.get("sub4a_6386_first_cluster_state"),
                        "S4b_6386_state": s4.get("sub4b_6385_first_cluster_state"),
                        "S5a_6386_state": s5.get("5a_6386_cluster_state"),
                        "S5b_6386_state": s5.get("5b_6386_cluster_state"),
                        "S6_all_ok": s6.get("all_nodes_cluster_ok"),
                    },
                    sort_keys=True,
                )
                ver = r.get("redis_version_actual") or r.get("redis_image")
                signatures.setdefault(sig, []).append(str(ver))

            if len(signatures) == 1:
                vers = ", ".join(next(iter(signatures.values())))
                lines.append(f"- **`slb_mode={mode}`**：所有被测版本（{vers}）核心行为**完全一致**。")
            else:
                lines.append(f"- **`slb_mode={mode}`**：检测到 **{len(signatures)} 组不同的跨版本行为**！")
                for idx, (sig, vers) in enumerate(signatures.items(), start=1):
                    lines.append(f"  - 组 {idx}（`{', '.join(vers)}`）：`{sig}`")
    lines.append("")

    # Main SLB table
    lines.append("## 2. SLB 无环回测试矩阵（S1–S6）")
    lines.append("")
    lines.append(
        "| Redis 版本 | SLB 模式 | S1 直接 SLB 建群（主 / 从 / 同机 PFAIL） | S2 真实 IP 切 SLB 故障转移 | "
        "S3 停止 6385 故障转移 | S3b 启动 6385 后 6386 视角（状态 / 6385 标志） | S3c 重启 6386 后 6386 视角 | "
        "S4a 先启动 6386 | S4b 先启动 6385 | S5a 全集群同时重启 | S5b 全集群滚动重启 | S6 快速分别重启 |"
    )
    lines.append("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for r in slb_reports:
        ver = f"`{r.get('redis_version_actual', '?')}`"
        mode = f"`{r.get('slb_mode', '?')}`"
        sc = r.get("scenarios", {})
        s1 = sc.get("S1", {}).get("summary", {})
        s2 = sc.get("S2", {}).get("summary", {})
        s3 = sc.get("S3", {}).get("summary", {})
        s4 = sc.get("S4", {}).get("summary", {})
        s5 = sc.get("S5", {}).get("summary", {})
        s6 = sc.get("S6", {}).get("summary", {})

        c_s1 = (
            f"{fmt_bool(s1.get('masters_cluster_ok'), '主ok', '主fail')} / "
            f"{fmt_bool(s1.get('slaves_cluster_ok'), '从ok', '从fail')} / "
            f"{s1.get('same_host_pfail_count', '-')}"
            if s1
            else "-"
        )
        c_s2 = fmt_bool(s2.get("failover_succeeded"), "成功", "失败") if s2 else "-"
        c_s3a = (
            f"{fmt_bool(s3.get('failover_succeeded'), '成功', '失败')} "
            f"（票数不足：{fmt_bool(s3.get('n6382_waiting_for_votes'), '是', '否')}）"
            if s3
            else "-"
        )
        c_s3b = (
            fmt_view(s3.get("phase_b_6386_cluster_state"), s3.get("phase_b_6386_sees_6385_flags"))
            if s3
            else "-"
        )
        c_s3c = (
            fmt_view(s3.get("phase_c_6386_cluster_state"), s3.get("phase_c_6386_sees_6385_flags"))
            if s3
            else "-"
        )
        c_s4a = (
            fmt_view(s4.get("sub4a_6386_first_cluster_state"), s4.get("sub4a_6386_first_sees_6385_flags"))
            if s4
            else "-"
        )
        c_s4b = (
            fmt_view(s4.get("sub4b_6385_first_cluster_state"), s4.get("sub4b_6385_first_sees_6385_flags"))
            if s4
            else "-"
        )
        c_s5a = (
            fmt_view(s5.get("5a_6386_cluster_state"), s5.get("5a_6386_sees_6385_flags"))
            if s5
            else "-"
        )
        c_s5b = (
            fmt_view(s5.get("5b_6386_cluster_state"), s5.get("5b_6386_sees_6385_flags"))
            if s5
            else "-"
        )
        c_s6 = (
            f"{fmt_bool(s6.get('all_nodes_cluster_ok'), '全部 ok', '异常')} "
            f"({','.join(s6.get('n6386_sees_6385_flags', []))})"
            if s6
            else "-"
        )

        lines.append(
            f"| {ver} | {mode} | {c_s1} | {c_s2} | {c_s3a} | {c_s3b} | {c_s3c} | "
            f"{c_s4a} | {c_s4b} | {c_s5a} | {c_s5b} | {c_s6} |"
        )
    lines.append("")

    # Control group table
    lines.append("## 3. 对照组验证（S7：`hairpin_ok` 与 `direct_ip`）")
    lines.append("")
    lines.append("| Redis 版本 | 模式 | 基线全连接 | 故障转移成功 | 原主节点 6385 降级为从节点 | 恢复后全部 ok 且无 fail/fail? |")
    lines.append("|---|---|---|---|---|---|")
    for r in ctrl_reports:
        ver = f"`{r.get('redis_version_actual', '?')}`"
        mode = f"`{r.get('slb_mode', '?')}`"
        s7 = r.get("scenarios", {}).get("S7", {}).get("summary", {})
        lines.append(
            f"| {ver} | {mode} | {fmt_bool(s7.get('baseline_all_connected'))} | "
            f"{fmt_bool(s7.get('failover_succeeded'))} | "
            f"{fmt_bool(s7.get('old_master_demoted_to_slave'))} | "
            f"{fmt_bool(s7.get('recovered_zero_pfail_fail'))} |"
        )
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Summarize Redis repro matrix results")
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--output-md", type=Path, default=Path("summary-all.md"))
    args = parser.parse_args()

    reports = load_reports(args.input_dir)
    md = build_markdown(reports)
    args.output_md.write_text(md, encoding="utf-8")
    print(md)

    gh_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if gh_summary:
        with open(gh_summary, "a", encoding="utf-8") as f:
            f.write(md + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
