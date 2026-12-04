"""服务端订阅管理：处理 Hello/重连、维护快照计划与未确认批次。

服务端不直接决定“边复制边交付”还是“缓存增量”——那是
:mod:`cdc_sub.scenario` 中两种发送策略的节奏；本模块只提供
会话级原语：发快照行、发提交批次、收 ACK、重放未确认批次。
"""
from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from typing import Optional

from .metrics import Metrics
from .model import Commit, Filter, Snapshot, SourceDB, ViewEvent, map_commit_to_events
from .transport import (
    Ack,
    CommitBatch,
    Hello,
    Link,
    Message,
    SnapshotChunk,
    SnapItem,
    SnapshotEnd,
    Welcome,
)


@dataclass
class SnapshotPlan:
    """一次订阅引导的一致快照计划（重连后可复用同一个冻结快照）。"""

    sub_id: str
    snapshot: Snapshot
    items: list[SnapItem]  # 按主键排序的全部匹配行

    @property
    def snap_lsn(self) -> int:
        return self.snapshot.snap_lsn

    def item_by_key(self, key: str) -> Optional[SnapItem]:
        for it in self.items:
            if it.key == key:
                return it
        return None


class ServerSession:
    """一条连接上的服务端会话。连接重置后由 Manager 新建，计划可复用。"""

    _sid = itertools.count(1)

    def __init__(
        self,
        manager: "SubscriptionManager",
        sub_id: str,
        link: Link,
        plan: SnapshotPlan,
        already_applied_snap_keys: Optional[set[str]] = None,
    ):
        self.manager = manager
        self.db = manager.db
        self.flt = manager.flt
        self.metrics = manager.metrics
        self.sub_id = sub_id
        self.link = link
        self.plan = plan
        self.session_id = f"sess-{next(self._sid):04d}"
        #: 本会话已发出（或重连时接收端已持久化应用）的快照基线键
        self.sent_snap_keys: set[str] = set(already_applied_snap_keys or ())
        #: 已发送但尚未收到 ACK 的提交批次（lsn -> batch），重连时重放
        self.unacked_batches: dict[int, CommitBatch] = {}
        self.acked_lsn: int = plan.snap_lsn
        self.acks_received: list[Ack] = []
        self.closed = False

    # ------------------------------------------------------------------ #
    # 发送原语
    # ------------------------------------------------------------------ #
    def send_welcome(self, mode: str) -> None:
        self.link.send(
            Welcome(
                session_id=self.session_id,
                sub_id=self.sub_id,
                mode=mode,
                snapshot_lsn=self.plan.snap_lsn,
                snapshot_total=len(self.plan.items),
            )
        )

    def send_snap_item(self, item: SnapItem) -> None:
        if item.key in self.sent_snap_keys:
            return
        self.sent_snap_keys.add(item.key)
        self.link.send(SnapshotChunk(snapshot_lsn=self.plan.snap_lsn, items=[item]))
        self.metrics.incr("snapshot_rows_sent")

    def send_snapshot_end(self) -> None:
        self.link.send(SnapshotEnd(snapshot_lsn=self.plan.snap_lsn, total=len(self.plan.items)))
        self.metrics.incr("snapshot_end_sent")

    def make_batch(self, commit: Commit, redelivery: bool = False) -> CommitBatch:
        events: list[ViewEvent] = map_commit_to_events(commit, self.flt)
        return CommitBatch(lsn=commit.lsn, txn_id=commit.txn_id, events=events, redelivery=redelivery)

    def dispatch_commit(self, commit: Commit) -> CommitBatch:
        """映射并发送一个提交边界；登记为未确认。"""
        batch = self.make_batch(commit)
        if not batch.events:
            # 过滤后无可见事件的提交也要推进服务端游标认知，但不发数据批次；
            # 仍记录一个空批次以便边界审计/ACK 推进（通过 note 机制）。
            self.metrics.incr("invisible_commits")
        self.link.send(batch)
        self.unacked_batches[batch.lsn] = batch
        self.metrics.incr("commit_batches_sent")
        self.metrics.incr(f"events_sent", len(batch.events))
        return batch

    def send_prepared(self, batch: CommitBatch) -> None:
        """发送一个已映射好的批次（缓冲策略回放缓存时使用）并登记未确认。"""
        self.link.send(batch)
        self.unacked_batches[batch.lsn] = batch
        self.metrics.incr("commit_batches_sent")
        self.metrics.incr("events_sent", len(batch.events))

    def replay_batch(self, batch: CommitBatch) -> None:
        """重连后重放旧连接上未获 ACK 的批次（at-least-once）。"""
        rb = CommitBatch(
            lsn=batch.lsn,
            txn_id=batch.txn_id,
            events=list(batch.events),
            redelivery=True,
        )
        self.link.send(rb)
        self.unacked_batches[rb.lsn] = rb
        self.metrics.incr("batches_replayed")

    # ------------------------------------------------------------------ #
    # 接收 ACK
    # ------------------------------------------------------------------ #
    def poll_acks(self) -> list[Ack]:
        acks: list[Ack] = []
        for msg in self.link.drain():
            if isinstance(msg, Ack):
                acks.append(msg)
                self.acks_received.append(msg)
                if msg.ack_lsn > self.acked_lsn:
                    self.acked_lsn = msg.ack_lsn
                # 确认到某个 LSN，则该 LSN 及之前的未确认批次都可清除
                for lsn in list(self.unacked_batches.keys()):
                    if lsn <= msg.ack_lsn:
                        del self.unacked_batches[lsn]
                self.metrics.incr("acks_received")
            # Hello 只在建连时由 Manager 处理；会话中途不应再有
        return acks

    def unacked_event_count(self) -> int:
        return sum(len(b.events) for b in self.unacked_batches.values())

    def close(self) -> None:
        self.closed = True


class SubscriptionManager:
    """持有源库、过滤条件与每个订阅者的快照计划；响应 Hello。"""

    def __init__(self, db: SourceDB, flt: Filter, metrics: Optional[Metrics] = None):
        self.db = db
        self.flt = flt
        self.metrics = metrics or Metrics("server")
        self.plans: dict[str, SnapshotPlan] = {}
        self.sessions: list[ServerSession] = []

    def get_or_create_plan(self, sub_id: str) -> SnapshotPlan:
        if sub_id not in self.plans:
            snap = self.db.snapshot()
            items = [
                SnapItem(key=k, row=row, ver=ver, index=i)
                for i, (k, row, ver) in enumerate(snap.matching_items(self.flt))
            ]
            self.plans[sub_id] = SnapshotPlan(sub_id=sub_id, snapshot=snap, items=items)
            self.metrics.incr("snapshots_created")
        return self.plans[sub_id]

    def handle_hello(self, link: Link, hello: Hello) -> ServerSession:
        """处理建连/重连 Hello，返回新会话（已发出 Welcome）。"""
        plan = self.get_or_create_plan(hello.sub_id)
        prog = hello.progress
        if prog is None:
            mode = "bootstrap"
            already_applied: set[str] = set()
        elif not prog.get("snapshot_done", False) and prog.get("snapshot_lsn") == plan.snap_lsn:
            mode = "snapshot-resume"
            # 以接收端磁盘进度为准：已应用的基线不必重发，合并逻辑据此跳过/前补
            already_applied = set(prog.get("snapshot_applied", []))
        else:
            mode = "tail"
            already_applied = set(prog.get("snapshot_applied", []))
        session = ServerSession(self, hello.sub_id, link, plan, already_applied_snap_keys=already_applied)
        self.sessions.append(session)
        session.send_welcome(mode)
        self.metrics.incr(f"hello_{mode}")
        return session
