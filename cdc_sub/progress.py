"""持久的订阅进度记录。

接收端把“已应用到哪个提交边界 / 快照哪些行已落盘 / 本地视图表 / 行版本”
在**同一个原子文件**里持久化：临时文件 + flush + fsync + os.replace +
目录 fsync。这样“先写接收端表、再发 ACK”的顺序下，ACK 丢失或连接重置后，
重连可以凭磁盘上的游标恢复，重投的批次也能凭 ``applied_lsn`` 幂等去重。

文件格式是人类可读 JSON（``state.json``），便于演示与排查。
"""
from __future__ import annotations

import json
import os
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from .model import Row


@dataclass
class Progress:
    """订阅进度（重连 Hello 时上报给服务端）。"""

    sub_id: str
    snapshot_lsn: Optional[int] = None
    snapshot_total: int = 0
    #: 已应用基线的快照主键（点式交付可能乱序提前，故用集合语义的列表）
    snapshot_applied: list[str] = field(default_factory=list)
    snapshot_done: bool = False
    #: 已连续应用的日志提交 LSN（提交边界游标）
    applied_lsn: int = 0
    #: 因重投而被幂等跳过的批次数
    duplicate_batches: int = 0
    #: 最近一次持久化时间
    updated_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "sub_id": self.sub_id,
            "snapshot_lsn": self.snapshot_lsn,
            "snapshot_total": self.snapshot_total,
            "snapshot_applied": list(self.snapshot_applied),
            "snapshot_done": self.snapshot_done,
            "applied_lsn": self.applied_lsn,
            "duplicate_batches": self.duplicate_batches,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Progress":
        return cls(
            sub_id=d["sub_id"],
            snapshot_lsn=d.get("snapshot_lsn"),
            snapshot_total=d.get("snapshot_total", 0),
            snapshot_applied=list(d.get("snapshot_applied", [])),
            snapshot_done=bool(d.get("snapshot_done", False)),
            applied_lsn=int(d.get("applied_lsn", 0)),
            duplicate_batches=int(d.get("duplicate_batches", 0)),
            updated_at=float(d.get("updated_at", 0.0)),
        )

    def snapshot_applied_set(self) -> set[str]:
        return set(self.snapshot_applied)


class DurableStateStore:
    """接收端状态的原子持久化（进度 + 本地过滤表 + 行版本表）。"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def exists(self) -> bool:
        return self.path.exists()

    def load(self) -> Optional[dict[str, Any]]:
        if not self.path.exists():
            return None
        with open(self.path, "r", encoding="utf-8") as f:
            return json.load(f)

    def load_progress(self, sub_id: str) -> Progress:
        data = self.load()
        if data is None:
            return Progress(sub_id=sub_id)
        p = Progress.from_dict(data["progress"])
        if p.sub_id != sub_id:
            raise ValueError(f"状态文件属于其他订阅者: {p.sub_id!r} != {sub_id!r}")
        return p

    def save(self, progress: Progress, table: dict[str, Row], vmap: dict[str, int]) -> None:
        progress.updated_at = time.time()
        payload = {
            "version": 1,
            "saved_at": progress.updated_at,
            "progress": progress.to_dict(),
            "table": table,
            "vmap": {k: int(v) for k, v in vmap.items()},
        }
        self._atomic_write_json(payload)

    def _atomic_write_json(self, payload: dict[str, Any]) -> None:
        directory = self.path.parent
        fd, tmp_name = tempfile.mkstemp(prefix=".state-", suffix=".tmp", dir=str(directory))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, indent=2, sort_keys=True)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_name, self.path)
            #  fsync 目录，保证 rename 持久化（某些 overlayfs 上可能不支持，忽略）
            try:
                dfd = os.open(str(directory), os.O_RDONLY)
                try:
                    os.fsync(dfd)
                finally:
                    os.close(dfd)
            except OSError:
                pass
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
