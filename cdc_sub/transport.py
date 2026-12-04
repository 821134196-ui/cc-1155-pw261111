"""订阅协议消息与带故障注入的内存链路。

链路是一个简化的“网络”：两个邮箱 + 可脚本化的故障规则。
- :class:`Wire` 保存 client→server / server→client 两个队列；
- 故障注入：丢弃指定提交 LSN 的 ACK（“接收端写入后丢确认”），
  以及清空队列模拟连接重置（重连由场景层新建 Wire 完成）。

消息全部是普通 dataclass，便于序列化日志；真实部署可把它们换成
JSON/protobuf over TCP，语义不变。
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional

from .model import ViewEvent


# --------------------------------------------------------------------------- #
# 协议消息
# --------------------------------------------------------------------------- #
@dataclass
class Hello:
    """订阅者→服务端：建连/重连，携带磁盘上的持久进度（首次为 None）。"""

    sub_id: str
    progress: Optional[dict[str, Any]] = None  # Progress.to_dict()


@dataclass
class Welcome:
    """服务端→订阅者：接纳会话并说明从哪里开始。"""

    session_id: str
    sub_id: str
    mode: str  # "bootstrap"（全新快照）| "snapshot-resume"（快照未完成续传）| "tail"（仅续日志）
    snapshot_lsn: Optional[int]
    snapshot_total: int = 0


@dataclass
class SnapshotChunk:
    """快照行块（本实现每块 1 行，点式交付时也可能是提前补的基线行）。"""

    snapshot_lsn: int
    items: list["SnapItem"]


@dataclass(frozen=True)
class SnapItem:
    key: str
    row: dict[str, Any]
    ver: int
    index: int  # 在有序快照列表中的位置（-1 表示前端补位，仍带原始 index）


@dataclass
class SnapshotEnd:
    snapshot_lsn: int
    total: int


@dataclass
class CommitBatch:
    """一个提交边界的全部过滤事件（保持提交原子性与 LSN 顺序）。"""

    lsn: int
    txn_id: str
    events: list[ViewEvent]
    redelivery: bool = False  # 重连后对未确认批次的重放


@dataclass
class Ack:
    """接收端→服务端：确认已**持久化应用**到的进度。"""

    ack_lsn: int  # 已应用的日志提交游标（快照阶段也可能等于 snapshot_lsn）
    snapshot_done: bool
    snapshot_applied: list[str]
    duplicate_batches: int = 0
    note: str = ""


Message = Any


# --------------------------------------------------------------------------- #
# 故障注入与链路
# --------------------------------------------------------------------------- #
@dataclass
class FaultRule:
    """脚本化故障。

    drop_ack_lsn: 丢弃第一个 ``Ack.ack_lsn == drop_ack_lsn`` 的确认（仅一次）。
    """

    drop_ack_lsn: Optional[int] = None
    drop_ack_max: int = 1
    dropped_acks: list[int] = field(default_factory=list)

    def maybe_drop_ack(self, ack: Ack) -> bool:
        if self.drop_ack_lsn is None:
            return False
        if ack.ack_lsn != self.drop_ack_lsn:
            return False
        if len(self.dropped_acks) >= self.drop_ack_max:
            return False
        self.dropped_acks.append(ack.ack_lsn)
        return True


class Wire:
    """一对方向的内存队列。``client`` 与 ``server`` 是两个 :class:`Link` 端点。"""

    def __init__(self, name: str = "wire", fault: Optional[FaultRule] = None):
        self.name = name
        self.fault = fault or FaultRule()
        self.to_server: deque[Message] = deque()
        self.to_client: deque[Message] = deque()
        self.reset_count = 0
        self.delivered_messages = 0
        self.dropped_messages: list[Message] = []
        self.client = Link(self, "client")
        self.server = Link(self, "server")

    def reset(self) -> None:
        """模拟连接重置：丢弃链路上所有未达消息。"""
        self.to_server.clear()
        self.to_client.clear()
        self.reset_count += 1

    # -- 供指标使用 --------------------------------------------------------- #
    def pending_event_count(self) -> int:
        """统计两个方向队列中数据消息携带的、尚未被对端取走的事件数。"""
        total = 0
        for m in list(self.to_server) + list(self.to_client):
            if isinstance(m, SnapshotChunk):
                total += len(m.items)
            elif isinstance(m, CommitBatch):
                total += len(m.events)
        return total

    def qdepth(self) -> int:
        return len(self.to_server) + len(self.to_client)


class Link:
    """链路一端：send 入队，recv 非阻塞取一条。"""

    def __init__(self, wire: Wire, side: str):
        self.wire = wire
        self.side = side  # "client"（订阅者）| "server"（源端服务）

    def send(self, msg: Message) -> None:
        if self.side == "client":
            # client -> server，ACK 经过故障规则
            if isinstance(msg, Ack) and self.wire.fault.maybe_drop_ack(msg):
                self.wire.dropped_messages.append(msg)
                return
            self.wire.to_server.append(msg)
        else:
            self.wire.to_client.append(msg)
        self.wire.delivered_messages += 1

    def recv(self) -> Optional[Message]:
        q = self.wire.to_client if self.side == "client" else self.wire.to_server
        if q:
            return q.popleft()
        return None

    def drain(self) -> list[Message]:
        out: list[Message] = []
        while True:
            m = self.recv()
            if m is None:
                break
            out.append(m)
        return out
