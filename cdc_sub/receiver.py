"""订阅端（接收端）：应用快照与提交事件、维护过滤视图、持久化进度。

正确性要点：
1. 每个提交批次按 LSN 连续应用；``lsn <= progress.applied_lsn`` 的重投批次
   直接判定为重复并跳过（仍回 ACK）——这是“写成功但 ACK 丢失 → 重连重投”
   场景下不产生重行的关键。
2. 快照基线行与日志事件携带行版本 ``ver``；乱序到达（点式交付可能提前补
   基线）时按版本单调应用，旧镜像不会复活已撤回的行。
3. 每次应用后先把“视图表 + 游标”原子落盘，再发 ACK（write-then-ack）。
4. 保留 :attr:`trace`：每次持久化后的表快照，供逐提交边界审计。
"""
from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any, Optional

from .model import UPSERT, WITHDRAW, Filter, Row, ViewEvent
from .progress import DurableStateStore, Progress
from .transport import (
    Ack,
    CommitBatch,
    Hello,
    Link,
    Message,
    SnapshotChunk,
    SnapshotEnd,
    Welcome,
)


@dataclass
class ApplyRecord:
    """一条实际生效的应用记录（审计用）。"""

    seq: int
    origin: str       # "snapshot" | "log"
    lsn: int
    key: str
    kind: str
    image: Optional[Row]
    duplicate: bool = False


class Subscriber:
    def __init__(
        self,
        sub_id: str,
        flt: Filter,
        state_store: DurableStateStore,
        link: Optional[Link] = None,
    ):
        self.sub_id = sub_id
        self.flt = flt
        self.store = state_store
        self.link = link
        self.progress: Progress = state_store.load_progress(sub_id)
        self.table: dict[str, Row] = {}
        self.vmap: dict[str, int] = {}
        self.apply_ledger: list[ApplyRecord] = []
        self.trace: list[dict[str, Any]] = []
        self.duplicate_batches = 0
        self.stale_skips = 0
        self.applied_snapshot_rows = 0
        self.applied_log_events = 0
        self.handled_welcome: Optional[Welcome] = None
        self._seq = 0
        self._load_table_if_persisted()
        self._snapshot_trace("init")

    # ------------------------------------------------------------------ #
    # 持久化恢复（模拟进程重启：从 state.json 还原表与游标）
    # ------------------------------------------------------------------ #
    def _load_table_if_persisted(self) -> None:
        data = self.store.load()
        if not data:
            return
        self.table = {k: copy.deepcopy(v) for k, v in data.get("table", {}).items()}
        self.vmap = {k: int(v) for k, v in data.get("vmap", {}).items()}
        # 恢复计数（演示用；ledger 不持久化也不影响协议正确性）
        p = Progress.from_dict(data["progress"])
        self.duplicate_batches = p.duplicate_batches

    @classmethod
    def recover(cls, sub_id: str, flt: Filter, state_path: str, link: Optional[Link] = None) -> "Subscriber":
        """从磁盘状态重建一个订阅者（持久进度记录的重启验证入口）。"""
        store = DurableStateStore(state_path)
        return cls(sub_id, flt, store, link)

    def set_link(self, link: Link) -> None:
        self.link = link

    # ------------------------------------------------------------------ #
    # 消息处理
    # ------------------------------------------------------------------ #
    def send_hello(self) -> None:
        assert self.link is not None
        self.link.send(Hello(self.sub_id, self.progress.to_dict()))

    def poll(self) -> int:
        """处理链路上所有已到达消息，返回处理条数。"""
        assert self.link is not None
        n = 0
        for msg in self.link.drain():
            self.handle(msg)
            n += 1
        return n

    def handle(self, msg: Message) -> None:
        if isinstance(msg, Welcome):
            self.handled_welcome = msg
            # 服务端告知快照总数（重连续传时以磁盘进度为准，不重置）
            if msg.snapshot_total and self.progress.snapshot_total == 0:
                self.progress.snapshot_total = msg.snapshot_total
                self._persist("welcome")
            return
        if isinstance(msg, SnapshotChunk):
            self._handle_snapshot_chunk(msg)
            return
        if isinstance(msg, SnapshotEnd):
            self.progress.snapshot_total = msg.total
            self.progress.snapshot_done = (
                len(set(self.progress.snapshot_applied)) >= self.progress.snapshot_total
            ) or self.progress.snapshot_done
            self._persist("snapshot-end")
            self._send_ack(ack_lsn=self.progress.applied_lsn, note="snapshot-end")
            return
        if isinstance(msg, CommitBatch):
            self._handle_commit_batch(msg)
            return
        # 其他消息忽略（如 Reset 由场景层处理）

    # ------------------------------------------------------------------ #
    # 应用逻辑
    # ------------------------------------------------------------------ #
    def _handle_snapshot_chunk(self, msg: SnapshotChunk) -> None:
        if self.progress.snapshot_lsn is None:
            self.progress.snapshot_lsn = msg.snapshot_lsn
        # 快照基点 S 的状态已包含所有 LSN<=S 的提交，因此日志游标的起点是 S：
        # 首个快照块到达后把 applied_lsn 下界抬到 S（重连续传时不会回退）。
        if self.progress.applied_lsn < msg.snapshot_lsn:
            self.progress.applied_lsn = msg.snapshot_lsn
        applied_set = self.progress.snapshot_applied_set()
        for item in msg.items:
            if item.key in applied_set:
                # 同一基线重复到达（重连重放等）：幂等跳过
                self._record("snapshot", msg.snapshot_lsn, item.key, UPSERT, item.row, duplicate=True)
                continue
            self._apply_versioned(item.key, item.row, item.ver, UPSERT)
            self.progress.snapshot_applied.append(item.key)
            applied_set.add(item.key)
            self.applied_snapshot_rows += 1
            self._record("snapshot", msg.snapshot_lsn, item.key, UPSERT, item.row)
        self._persist(f"snap-chunk:{len(msg.items)}")
        self._send_ack(ack_lsn=self.progress.applied_lsn, note="snapshot-chunk")

    def _handle_commit_batch(self, batch: CommitBatch) -> None:
        # —— 幂等去重：该提交边界已持久化应用过（ACK 丢失后的重投）——
        if batch.lsn <= self.progress.applied_lsn:
            self.duplicate_batches += 1
            self.progress.duplicate_batches = self.duplicate_batches
            for ev in batch.events:
                self._record("log", batch.lsn, ev.key, ev.kind, ev.image, duplicate=True)
            self._persist(f"dup-batch:{batch.lsn}")
            self._send_ack(ack_lsn=self.progress.applied_lsn, note=f"duplicate-{batch.lsn}")
            return

        # 正常的连续边界批次（协议保证按 LSN 有序）
        if batch.lsn != self.progress.applied_lsn + 1:
            # 允许快照阶段 applied_lsn 仍为 S 之后的连续推进；出现空洞说明协议错误
            raise RuntimeError(
                f"提交批次乱序/空洞: 收到 lsn={batch.lsn}, 已应用 applied_lsn={self.progress.applied_lsn}"
            )

        for ev in batch.events:
            self._apply_event(ev)
            self.applied_log_events += 1
            self._record("log", batch.lsn, ev.key, ev.kind, ev.image)

        self.progress.applied_lsn = batch.lsn
        # 快照是否完成以 SnapshotEnd + 已收齐为准（SnapshotEnd 可能稍后到）
        if self.progress.snapshot_total and len(set(self.progress.snapshot_applied)) >= self.progress.snapshot_total:
            self.progress.snapshot_done = True
        self._persist(f"commit:{batch.lsn}")  # 先持久化写入
        self._send_ack(ack_lsn=batch.lsn, note="commit")  # 再发 ACK（可能被链路丢弃）

    def _apply_event(self, ev: ViewEvent) -> None:
        if ev.kind == UPSERT:
            self._apply_versioned(ev.key, ev.image, ev.ver, UPSERT)
        elif ev.kind == WITHDRAW:
            self._apply_versioned(ev.key, None, ev.ver, WITHDRAW)
        else:  # pragma: no cover
            raise ValueError(f"未知事件类型 {ev.kind!r}")

    def _apply_versioned(self, key: str, image: Optional[Row], ver: int, kind: str) -> None:
        """按行版本单调应用：旧版本不得覆盖/复活新版本状态。"""
        cur_ver = self.vmap.get(key, -1)
        if ver < cur_ver:
            self.stale_skips += 1
            return
        if kind == UPSERT:
            self.table[key] = copy.deepcopy(image)
        else:
            self.table.pop(key, None)
        self.vmap[key] = ver

    # ------------------------------------------------------------------ #
    # 持久化 / ACK / 追踪
    # ------------------------------------------------------------------ #
    def _persist(self, phase: str) -> None:
        self.store.save(self.progress, self.table, self.vmap)
        self._snapshot_trace(phase)

    def _snapshot_trace(self, phase: str) -> None:
        self.trace.append(
            {
                "phase": phase,
                "applied_lsn": self.progress.applied_lsn,
                "snapshot_lsn": self.progress.snapshot_lsn,
                "snapshot_done": self.progress.snapshot_done,
                "snapshot_applied": list(self.progress.snapshot_applied),
                "table": copy.deepcopy(self.table),
                "vmap": dict(self.vmap),
                "duplicate_batches": self.duplicate_batches,
                "seq": len(self.trace),
            }
        )

    def _send_ack(self, ack_lsn: int, note: str) -> None:
        if self.link is None:
            return
        self.link.send(
            Ack(
                ack_lsn=ack_lsn,
                snapshot_done=self.progress.snapshot_done,
                snapshot_applied=list(self.progress.snapshot_applied),
                duplicate_batches=self.duplicate_batches,
                note=note,
            )
        )

    def _record(
        self,
        origin: str,
        lsn: int,
        key: str,
        kind: str,
        image: Optional[Row],
        duplicate: bool = False,
    ) -> None:
        self._seq += 1
        self.apply_ledger.append(
            ApplyRecord(self._seq, origin, lsn, key, kind, copy.deepcopy(image), duplicate)
        )

    # ------------------------------------------------------------------ #
    # 校验辅助
    # ------------------------------------------------------------------ #
    def table_sorted(self) -> dict[str, Row]:
        return {k: self.table[k] for k in sorted(self.table)}

    def live_duplicate_keys(self) -> list[str]:
        """键控表结构上不可能有重复主键；这里返回 vmap/table 不一致等异常键。"""
        return [k for k in self.table if k in self.vmap and self.vmap[k] < 0]
