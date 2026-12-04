"""校验与审计：最终表比对 + 逐提交边界的丢行/重行检查。

两类检查：

1. **实时最终表**：订阅端内存中的过滤表 vs 源库重放的最终期望表（最直接的
   “订阅端最终表”检查）。
2. **逐提交边界审计**：订阅端持久化/记录的每一条**实际生效应用记录**
   （:attr:`Subscriber.apply_ledger`）按规范顺序在每个 LSN 边界物化，
   与源日志重放的预言机逐边界比对。点式交付虽然应用顺序交错，但每条记录
   都是接收端真实写入；按 ``(快照基线按主键, 日志按 lsn/seq)`` 物化后，
   任何丢事件、错误撤回、重复生效都会在对应边界暴露。
"""
from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any, Optional

from .model import WITHDRAW, UPSERT, Filter, Row, oracle_filtered
from .receiver import Subscriber


@dataclass
class TableDiff:
    expected_count: int
    actual_count: int
    missing: list[str] = field(default_factory=list)       # 应有却没有（丢行）
    extra: list[str] = field(default_factory=list)         # 不应有却有（多行/残留）
    mismatched: list[str] = field(default_factory=list)   # 同键但镜像不一致
    duplicate_live_keys: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not (self.missing or self.extra or self.mismatched or self.duplicate_live_keys)

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "expected_count": self.expected_count,
            "actual_count": self.actual_count,
            "missing": self.missing,
            "extra": self.extra,
            "mismatched": self.mismatched,
            "duplicate_live_keys": self.duplicate_live_keys,
        }


def diff_tables(actual: dict[str, Row], expected: dict[str, Row]) -> TableDiff:
    missing = sorted(k for k in expected if k not in actual)
    extra = sorted(k for k in actual if k not in expected)
    mismatched = sorted(
        k for k in expected.keys() & actual.keys()
        if actual[k] != expected[k]
    )
    # 键控表本身无重复主键；这里检测任何异常（例如空键/版本异常）
    dup = sorted(k for k, v in actual.items() if not isinstance(v, dict))
    return TableDiff(
        expected_count=len(expected),
        actual_count=len(actual),
        missing=missing,
        extra=extra,
        mismatched=mismatched,
        duplicate_live_keys=dup,
    )


@dataclass
class BoundaryCheck:
    lsn: int
    kind: str  # "snapshot-base" | "commit"
    diff: TableDiff
    effective_records: int
    duplicate_records: int

    @property
    def ok(self) -> bool:
        return self.diff.ok

    def as_dict(self) -> dict[str, Any]:
        d = self.diff.as_dict()
        d.update(
            {
                "lsn": self.lsn,
                "kind": self.kind,
                "effective_records": self.effective_records,
                "duplicate_records": self.duplicate_records,
                "ok": self.ok,
            }
        )
        return d


def materialize_ledger_at(
    subscriber: Subscriber,
    base_lsn: int,
    until_lsn: int,
) -> dict[str, Row]:
    """用接收端实际生效的应用记录，规范物化到 ``until_lsn`` 边界。"""
    table: dict[str, Row] = {}
    ledger = subscriber.apply_ledger

    # 1) 快照基线（边界 base_lsn 的状态）：每个键只有一条生效记录，按主键规范应用
    snap_recs = [r for r in ledger if r.origin == "snapshot" and not r.duplicate]
    for r in sorted(snap_recs, key=lambda r: r.key):
        if r.kind == UPSERT:
            table[r.key] = copy.deepcopy(r.image)
        else:
            table.pop(r.key, None)

    # 2) 日志提交 ≤ until_lsn：按 (lsn, 应用序号) 重放
    log_recs = [r for r in ledger if r.origin == "log" and not r.duplicate and r.lsn <= until_lsn]
    for r in sorted(log_recs, key=lambda r: (r.lsn, r.seq)):
        if r.kind == UPSERT:
            table[r.key] = copy.deepcopy(r.image)
        elif r.kind == WITHDRAW:
            table.pop(r.key, None)
    return table


def audit_boundaries(
    subscriber: Subscriber,
    db,
    flt: Filter,
    base_lsn: int,
    final_lsn: Optional[int] = None,
) -> list[BoundaryCheck]:
    """对快照基点及之后每个提交边界逐一审计。"""
    final_lsn = db.committed_lsn if final_lsn is None else final_lsn
    checks: list[BoundaryCheck] = []

    # 快照基点 S：期望 = 快照时刻过滤视图
    expected_base = oracle_filtered(db.log, flt, base_lsn)
    actual_base = materialize_ledger_at(subscriber, base_lsn, base_lsn)
    eff_base = sum(1 for r in subscriber.apply_ledger if r.origin == "snapshot" and not r.duplicate)
    dup_base = sum(1 for r in subscriber.apply_ledger if r.origin == "snapshot" and r.duplicate)
    checks.append(
        BoundaryCheck(base_lsn, "snapshot-base", diff_tables(actual_base, expected_base), eff_base, dup_base)
    )

    for lsn in range(base_lsn + 1, final_lsn + 1):
        expected = oracle_filtered(db.log, flt, lsn)
        actual = materialize_ledger_at(subscriber, base_lsn, lsn)
        eff = sum(
            1 for r in subscriber.apply_ledger
            if r.origin == "log" and not r.duplicate and r.lsn <= lsn
        )
        dup = sum(
            1 for r in subscriber.apply_ledger
            if r.origin == "log" and r.duplicate and r.lsn <= lsn
        )
        checks.append(BoundaryCheck(lsn, "commit", diff_tables(actual, expected), eff, dup))
    return checks


def audit_live_final(subscriber: Subscriber, db, flt: Filter) -> BoundaryCheck:
    expected = oracle_filtered(db.log, flt, db.committed_lsn)
    diff = diff_tables(subscriber.table, expected)
    return BoundaryCheck(
        db.committed_lsn,
        "live-final",
        diff,
        effective_records=len([r for r in subscriber.apply_ledger if not r.duplicate]),
        duplicate_records=len([r for r in subscriber.apply_ledger if r.duplicate]),
    )


def summarize_boundary_checks(checks: list[BoundaryCheck]) -> dict[str, Any]:
    failed = [c for c in checks if not c.ok]
    return {
        "boundaries_checked": len(checks),
        "passed": len(checks) - len(failed),
        "failed": len(failed),
        "total_missing": sum(len(c.diff.missing) for c in checks),
        "total_extra": sum(len(c.diff.extra) for c in checks),
        "total_mismatched": sum(len(c.diff.mismatched) for c in checks),
        "duplicate_records_seen": sum(c.duplicate_records for c in checks),
        "failures": [
            {
                "lsn": c.lsn,
                "kind": c.kind,
                **c.diff.as_dict(),
            }
            for c in failed
        ],
    }
