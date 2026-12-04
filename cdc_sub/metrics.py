"""积压与计数指标：逐步骤采样队列深度，统计积压峰值与事件计数。"""
from __future__ import annotations

import csv
import dataclasses
from pathlib import Path
from typing import Any, Optional


@dataclasses.dataclass
class Sample:
    step: int
    phase: str
    scan_pos: int
    strategy_held: int   # 策略内部缓存/待发的事件数（缓冲策略的增量缓存）
    unacked_events: int  # 已发出但未收到 ACK 的事件数
    wire_events: int     # 链路邮箱中尚未被取走的事件数
    receiver_pending: int  # 接收端已取到但...（本实现同步 poll，通常为 0）
    total_backlog: int
    applied_lsn: int
    snap_applied: int

    def as_row(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


class Metrics:
    def __init__(self, mode: str):
        self.mode = mode
        self.samples: list[Sample] = []
        self.step = 0
        self.counters: dict[str, int] = {}

    def incr(self, name: str, n: int = 1) -> None:
        self.counters[name] = self.counters.get(name, 0) + n

    def sample(
        self,
        phase: str,
        strategy_held: int = 0,
        unacked_events: int = 0,
        wire_events: int = 0,
        receiver_pending: int = 0,
        applied_lsn: int = 0,
        snap_applied: int = 0,
        scan_pos: int = 0,
    ) -> Sample:
        self.step += 1
        total = strategy_held + unacked_events + wire_events + receiver_pending
        s = Sample(
            step=self.step,
            phase=phase,
            scan_pos=scan_pos,
            strategy_held=strategy_held,
            unacked_events=unacked_events,
            wire_events=wire_events,
            receiver_pending=receiver_pending,
            total_backlog=total,
            applied_lsn=applied_lsn,
            snap_applied=snap_applied,
        )
        self.samples.append(s)
        return s

    @property
    def peak_backlog(self) -> int:
        return max((s.total_backlog for s in self.samples), default=0)

    @property
    def peak_strategy_held(self) -> int:
        return max((s.strategy_held for s in self.samples), default=0)

    @property
    def peak_unacked(self) -> int:
        return max((s.unacked_events for s in self.samples), default=0)

    def write_csv(self, path: str | Path) -> None:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        if not self.samples:
            return
        with open(path, "w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(self.samples[0].as_row().keys()))
            writer.writeheader()
            for s in self.samples:
                writer.writerow(s.as_row())

    def summary(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "samples": len(self.samples),
            "peak_backlog_events": self.peak_backlog,
            "peak_strategy_held_events": self.peak_strategy_held,
            "peak_unacked_events": self.peak_unacked,
            "counters": dict(self.counters),
        }
