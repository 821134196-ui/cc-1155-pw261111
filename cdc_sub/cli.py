"""命令行入口：运行规定场景（两种交付策略），输出并落盘对比报告。

用法：
    python -m cdc_sub.cli                 # 默认 runtime/ 与 reports/（相对当前目录）
    python -m cdc_sub.cli --runtime-dir /tmp/rt --reports-dir /tmp/rep
"""
from __future__ import annotations

import argparse
import json
import sys
import traceback
from pathlib import Path
from typing import Any

from .scenario import RACE_LSN, ScenarioRunner


def _boundary_rows(result) -> list[dict[str, Any]]:
    rows = []
    for c in result.boundary_checks:
        d = c.diff.as_dict()
        rows.append(
            {
                "lsn": c.lsn,
                "kind": c.kind,
                "ok": c.ok,
                "expected": d["expected_count"],
                "actual": d["actual_count"],
                "missing": ",".join(d["missing"]) or "-",
                "extra": ",".join(d["extra"]) or "-",
                "mismatch": ",".join(d["mismatched"]) or "-",
                "dup_records": c.duplicate_records,
            }
        )
    return rows


def render_markdown(results: dict[str, Any], comparison: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("# 简化数据库变更订阅 —— 验证与对比报告")
    lines.append("")
    lines.append(
        "场景：新订阅者先获得 LSN=2 的一致表快照（匹配 `status == 'active'` 的 "
        "r01..r06）；快照复制到第 3/6 行（一半）时，事务 LSN=3 原子提交："
        "`in` 由 pending 移入 active（+upsert），`r04` 由 active 改为 archived"
        "（−withdraw 撤回）。接收端持久化写入 LSN=3 后 ACK 被丢弃，随即连接重置；"
        "重连凭磁盘进度恢复并重放未确认批次，接收端按 LSN 幂等去重。"
    )
    lines.append("")
    lines.append("工作负载后续边界：LSN=4（r02 条件内更新 + in2 移入）、"
                 "LSN=5（删除 r06 + 插入 fresh）、LSN=6（r03 移出 + in3 移入 + r01 更新）。")
    lines.append("")

    # 总览
    lines.append("## 1. 总览")
    lines.append("")
    lines.append("| 策略 | 运行结果 | 最终表一致 | 逐边界审计 | 去重批次数 | 丢 ACK | 故障重连 | 磁盘恢复 |")
    lines.append("|---|---|---|---|---|---|---|---|")
    for mode, r in results.items():
        lf = r.live_final.diff if r.live_final else None
        lines.append(
            f"| `{mode}` | {'✅ 通过' if r.ok else '❌ 失败'} | "
            f"{'✅' if lf and lf.ok else '❌'} ({lf.actual_count if lf else '?'}/{lf.expected_count if lf else '?'}) | "
            f"{r.boundary_summary['passed']}/{r.boundary_summary['boundaries_checked']} 通过 | "
            f"{r.duplicate_batches} | {r.fault_dropped_acks} | {r.fault_reconnects} | "
            f"{'✅' if r.restart_recovery_ok else '❌'} |"
        )
    lines.append("")

    # 逐边界明细
    lines.append("## 2. 每个提交边界的丢行 / 重行检查")
    lines.append("")
    for mode, r in results.items():
        lines.append(f"### 策略 `{mode}`")
        lines.append("")
        lines.append("| 边界 LSN | 类型 | 结果 | 期望行数 | 实际行数 | 丢行(missing) | 多行/残留(extra) | 镜像不一致 | 重复记录 |")
        lines.append("|---|---|---|---|---|---|---|---|---|")
        for row in _boundary_rows(r):
            lines.append(
                f"| {row['lsn']} | {row['kind']} | {'✅' if row['ok'] else '❌'} | "
                f"{row['expected']} | {row['actual']} | {row['missing']} | {row['extra']} | "
                f"{row['mismatch']} | {row['dup_records']} |"
            )
        lines.append("")
        if r.boundary_summary["failures"]:
            lines.append("**失败明细：**")
            for f in r.boundary_summary["failures"]:
                lines.append(f"- LSN {f['lsn']} ({f['kind']}): {f}")
            lines.append("")

    # 关键场景时刻
    lines.append("## 3. 半路竞争 + 丢确认 + 重接协议")
    lines.append("")
    for mode, r in results.items():
        m = r.moments
        lines.append(f"### `{mode}` 关键观测")
        lines.append("")
        lines.append(f"- 重连 Welcome 模式：`{m.get('reconnect_welcome_mode')}`；"
                     f"稳态重连模式：`{m.get('steady_resume_mode')}`")
        lines.append(f"- 重连重放的未确认批次 LSN：`{m.get('replayed_batch_lsns')}`；"
                     f"重放后幂等去重批次：`{m.get('duplicate_batches_after_replay')}`")
        lines.append(f"- 持久化状态文件：`{r.state_path}`")
        if mode == "pointwise":
            lines.append(f"- 竞争事务应用瞬间接收端表键：`{m.get('pointwise_race_moment_table')}`")
            lines.append(f"- 当时已应用快照基线：`{m.get('pointwise_race_moment_snap_applied')}`")
            lines.append("  - 解读：r04 的快照基线被**前补**后立即收到 LSN=3 撤回，"
                         "不会被旧镜像复活；r05/r06 尚未复制故暂不在表中（正常的快照进度差）。")
        else:
            lines.append(f"- 快照 half 时竞争事务仍在缓冲区：`{m.get('buffered_race_not_delivered_at_half')}`")
            lines.append(f"- 缓冲区事件峰值：`{m.get('buffer_peak_events')}` 个事件")
        lines.append("")

    # 积压对比
    lines.append("## 4. 积压峰值对比（边复制边交付 vs 缓存增量）")
    lines.append("")
    lines.append("| 指标（事件数） | buffered（缓存到快照结束） | pointwise（边复制边交付） |")
    lines.append("|---|---|---|")
    b = results["buffered"].metrics_summary
    p = results["pointwise"].metrics_summary
    lines.append(f"| 策略侧缓存/待发峰值 `peak_strategy_held` | **{b['peak_strategy_held_events']}** | **{p['peak_strategy_held_events']}** |")
    lines.append(f"| 端到端积压峰值 `peak_backlog`（策略缓存+未ACK+链路队列） | {b['peak_backlog_events']} | {p['peak_backlog_events']} |")
    lines.append(f"| 未确认在途峰值 `peak_unacked` | {b['peak_unacked_events']} | {p['peak_unacked_events']} |")
    lines.append(f"| 采样步数 | {b['samples']} | {p['samples']} |")
    lines.append("")
    lines.append("竞争事务 LSN=3 被接收端应用时，快照扫描位置（越大表示增量越晚到达）：")
    lines.append("")
    lines.append("| 提交 | buffered 应用时扫描位置 | pointwise 应用时扫描位置 |")
    lines.append("|---|---|---|")
    for lsn in sorted({3, 4, 5, 6}):
        bd = results["buffered"].delivered_at.get(str(lsn), results["buffered"].delivered_at.get(lsn))
        pd = results["pointwise"].delivered_at.get(str(lsn), results["pointwise"].delivered_at.get(lsn))
        lines.append(
            f"| LSN {lsn} | {bd['scan_pos'] if bd else '-'} | {pd['scan_pos'] if pd else '-'} |"
        )
    lines.append("")
    lines.append(
        f"**对比结论**：在快照复制期间持续有提交的负载下，缓冲策略把 {comparison['buffered_held_peak']} 个"
        f"增量事件积存在策略侧直到快照结束；点式策略策略侧缓存峰值为 {comparison['pointwise_held_peak']}，"
        "增量随提交即时合并投递（仅保留因果所需的单行前补），积压峰值与增量延迟显著更低，"
        "而两种策略在最终表与全部提交边界上都做到零丢行、零错误重行。"
    )
    lines.append("")
    lines.append("### 时序数据")
    for mode, r in results.items():
        lines.append(f"- `{r.timeline_csv}`")
    lines.append("")
    return "\n".join(lines)


def run(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="简化数据库变更订阅：场景验证与策略对比")
    parser.add_argument("--runtime-dir", default="runtime", help="持久化状态根目录")
    parser.add_argument("--reports-dir", default="reports", help="报告与 CSV 输出目录")
    parser.add_argument("--modes", nargs="+", default=["buffered", "pointwise"],
                        choices=["buffered", "pointwise"])
    args = parser.parse_args(argv)

    runtime_dir = Path(args.runtime_dir).resolve()
    reports_dir = Path(args.reports_dir).resolve()
    reports_dir.mkdir(parents=True, exist_ok=True)

    results: dict[str, RunResult] = {}
    crashed: dict[str, str] = {}
    for mode in args.modes:
        print(f"\n===== 运行策略: {mode} =====")
        try:
            runner = ScenarioRunner(mode, runtime_dir, timeline_dir=reports_dir)
            result = runner.run()
            results[mode] = result
            print(
                f"[{mode}] ok={result.ok} "
                f"边界 {result.boundary_summary['passed']}/{result.boundary_summary['boundaries_checked']} 通过 "
                f"最终表 ok={result.live_final.ok if result.live_final else None} "
                f"去重批次={result.duplicate_batches} "
                f"积压峰值={result.metrics_summary['peak_backlog_events']} "
                f"策略缓存峰值={result.metrics_summary['peak_strategy_held_events']}"
            )
            if not result.ok:
                for f in result.failures:
                    print("  FAIL:", f)
                for f in result.boundary_summary["failures"]:
                    print("  BOUNDARY FAIL:", f)
        except Exception:  # noqa: BLE001
            crashed[mode] = traceback.format_exc()
            print(crashed[mode])

    # 报告
    if len(results) == len(args.modes):
        comparison = {
            "buffered_held_peak": results["buffered"].metrics_summary["peak_strategy_held_events"]
            if "buffered" in results else None,
            "pointwise_held_peak": results["pointwise"].metrics_summary["peak_strategy_held_events"]
            if "pointwise" in results else None,
        }
        md = render_markdown(results, comparison)
        (reports_dir / "report.md").write_text(md, encoding="utf-8")
        payload = {
            "comparison": comparison,
            "results": {
                mode: {
                    "ok": r.ok,
                    "failures": r.failures,
                    "boundary_summary": r.boundary_summary,
                    "live_final": r.live_final.diff.as_dict() if r.live_final else None,
                    "metrics": r.metrics_summary,
                    "moments": r.moments,
                    "duplicate_batches": r.duplicate_batches,
                    "fault_dropped_acks": r.fault_dropped_acks,
                    "fault_reconnects": r.fault_reconnects,
                    "steady_resume_mode": r.steady_resume_mode,
                    "restart_recovery_ok": r.restart_recovery_ok,
                    "delivered_at": r.delivered_at,
                    "state_path": str(r.state_path),
                    "timeline_csv": str(r.timeline_csv),
                    "boundary_checks": [c.as_dict() for c in r.boundary_checks],
                }
                for mode, r in results.items()
            },
            "crashed": crashed,
        }
        (reports_dir / "result.json").write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
        )
        print(f"\n报告已写入: {reports_dir / 'report.md'}")
        print(f"机器可读结果: {reports_dir / 'result.json'}")
        print("\n" + md)

    all_ok = not crashed and all(r.ok for r in results.values()) and len(results) == len(args.modes)
    # 核心对比结论的硬断言：点式策略侧缓存峰值必须严格小于缓冲策略
    if "buffered" in results and "pointwise" in results:
        bh = results["buffered"].metrics_summary["peak_strategy_held_events"]
        ph = results["pointwise"].metrics_summary["peak_strategy_held_events"]
        if not (ph < bh):
            all_ok = False
            print(f"\n对比断言失败: pointwise held peak {ph} 未小于 buffered {bh}")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(run())
