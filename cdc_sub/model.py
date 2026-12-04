"""简化数据库变更订阅 (simplified CDC) —— 核心数据模型。

包含：
- :class:`SourceDB`：一个带单调提交号 (LSN) 提交日志的简化表存储；
- :class:`Txn`：事务，支持 insert/update/delete，提交时原子写入一条 Commit；
- :class:`Filter`：作用在“可更新列”上的订阅过滤条件，并把行变更分类为
  upsert（进入/留在条件内）或 withdraw（移出条件，即撤回）。

设计为纯 Python 标准库、单线程确定性驱动（测试与演示用），
但消息协议与持久化接口按真实 CDC 系统的边界划分，可替换为 socket / sqlite。
"""
from __future__ import annotations

import copy
import itertools
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

Row = dict[str, Any]

# 事件种类：
#   upsert   —— 订阅视图中该行存在（新进入条件 或 条件内更新），携带完整行镜像
#   withdraw —— 该行移出过滤条件（或被删除），订阅端必须把它从视图中撤回
UPSERT = "upsert"
WITHDRAW = "withdraw"


@dataclass(frozen=True)
class Change:
    """单行在一个事务里的变更。before/after 为完整行镜像，缺失表示不存在。"""

    key: str
    op: str  # "insert" | "update" | "delete"
    before: Optional[Row]
    after: Optional[Row]


@dataclass
class Commit:
    """一次原子提交：一个单调 LSN + 该事务的全部行变更。"""

    lsn: int
    txn_id: str
    changes: list[Change]
    note: str = ""

    def event_keys(self) -> list[str]:
        return [c.key for c in self.changes]


@dataclass(frozen=True)
class ViewEvent:
    """过滤后的订阅事件（一个提交可产生 0..n 个）。"""

    kind: str  # UPSERT | WITHDRAW
    key: str
    image: Optional[Row]  # upsert 时为 after 镜像；withdraw 时为 None
    lsn: int  # 产生该事件的提交 LSN（快照基线事件取快照点 S）
    ver: int  # 行版本号：该行最后一次被修改的提交 LSN（用于乱序/重投的版本比较）
    origin: str = "log"  # "log" | "snapshot"

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "key": self.key,
            "image": copy.deepcopy(self.image),
            "lsn": self.lsn,
            "ver": self.ver,
            "origin": self.origin,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "ViewEvent":
        return cls(
            kind=d["kind"],
            key=d["key"],
            image=copy.deepcopy(d.get("image")),
            lsn=d["lsn"],
            ver=d["ver"],
            origin=d.get("origin", "log"),
        )


class Filter:
    """行过滤条件，例如 ``status == 'active'``。

    过滤列是可更新列：同一行可能在 active / pending / archived 之间迁移，
    迁移出条件时必须产生 withdraw。
    """

    def __init__(self, column: str = "status", value: Any = "active"):
        self.column = column
        self.value = value

    def match(self, row: Optional[Row]) -> bool:
        return bool(row) and row.get(self.column) == self.value

    def describe(self) -> str:
        return f"{self.column} == {self.value!r}"

    def classify(self, change: Change, lsn: int, row_ver: Optional[int] = None) -> Optional[ViewEvent]:
        """把一条原始行变更映射为过滤视图事件；与条件无关的变更返回 None。"""
        in_before = self.match(change.before)
        in_after = self.match(change.after)
        ver = row_ver if row_ver is not None else lsn
        if in_after:
            # 新进入条件，或一直在条件内被更新 —— 都下发完整镜像（upsert）
            return ViewEvent(UPSERT, change.key, copy.deepcopy(change.after), lsn, ver, "log")
        if in_before and not in_after:
            # 从条件内移出（更新过滤列）或被删除 —— 必须撤回
            return ViewEvent(WITHDRAW, change.key, None, lsn, lsn, "log")
        return None


class Txn:
    """一个事务句柄。所有修改在 :meth:`commit` 时一次性原子提交。

    同一键在一个事务内多次修改会按键合并（保留首次 before、最终 after），
    因此每个提交对每个键至多有一条 Change —— 这也是“每个提交边界”
    幂等去重以 LSN 为键成立的前提。
    """

    _ids = itertools.count(1)

    def __init__(self, db: "SourceDB", note: str = ""):
        self.db = db
        self.txn_id = f"txn-{next(self._ids):04d}"
        self.note = note
        self._before: dict[str, Optional[Row]] = {}
        self._overlay: dict[str, Row] = {}  # 事务内该键的最终行镜像
        self._deleted: set[str] = set()
        self._order: list[str] = []

    def _remember_order(self, key: str) -> None:
        if key not in self._before and key not in self._overlay and key not in self._deleted:
            self._order.append(key)

    def insert(self, key: str, row: Row) -> "Txn":
        if key in self.db.rows or key in self._overlay or key in self._deleted:
            raise KeyError(f"insert 失败：键 {key!r} 已存在")
        self._before[key] = copy.deepcopy(self.db.rows.get(key))
        self._overlay[key] = copy.deepcopy(row)
        self._order.append(key)
        return self

    def update(self, key: str, **patch: Any) -> "Txn":
        current = self._overlay.get(key)
        if current is None and key not in self._deleted:
            current = self.db.rows.get(key)
        if current is None or key in self._deleted:
            raise KeyError(f"update 失败：键 {key!r} 不存在")
        if key not in self._before:
            self._before[key] = copy.deepcopy(self.db.rows.get(key))
        after = copy.deepcopy(current)
        after.update(copy.deepcopy(patch))
        self._overlay[key] = after
        if key not in self._order:
            self._order.append(key)
        return self

    def delete(self, key: str) -> "Txn":
        current = self._overlay.get(key, self.db.rows.get(key))
        if current is None or key in self._deleted:
            raise KeyError(f"delete 失败：键 {key!r} 不存在")
        if key not in self._before:
            self._before[key] = copy.deepcopy(self.db.rows.get(key))
        self._deleted.add(key)
        self._overlay.pop(key, None)
        if key not in self._order:
            self._order.append(key)
        return self

    def build_changes(self) -> list[Change]:
        changes: list[Change] = []
        for key in self._order:
            before = self._before.get(key)
            if key in self._deleted:
                changes.append(Change(key, "delete", before, None))
            elif key in self._overlay:
                after = self._overlay[key]
                op = "insert" if before is None else "update"
                changes.append(Change(key, op, before, copy.deepcopy(after)))
        return changes

    def commit(self) -> Commit:
        changes = self.build_changes()
        if not changes:
            raise RuntimeError("空事务不能提交")
        return self.db._commit_txn(self, changes)


class SourceDB:
    """简化的源数据库：当前表 + 只追加的提交日志（WAL 语义）。

    提交号 LSN 从 1 开始连续递增；每个 :class:`Commit` 是一个原子边界。
    """

    def __init__(self, name: str = "source"):
        self.name = name
        self.rows: dict[str, Row] = {}
        #: 每个键最后一次被修改的提交 LSN（快照行版本号）
        self.row_ver: dict[str, int] = {}
        self.log: list[Commit] = []
        self._txn_seq = itertools.count(1)

    @property
    def committed_lsn(self) -> int:
        return len(self.log)

    def begin(self, note: str = "") -> Txn:
        return Txn(self, note=note)

    def _commit_txn(self, txn: Txn, changes: list[Change]) -> Commit:
        lsn = self.committed_lsn + 1
        # 先构造提交记录，再原子地应用全部变更（单线程驱动下即原子提交点）
        commit = Commit(lsn=lsn, txn_id=txn.txn_id, changes=list(changes), note=txn.note)
        for ch in commit.changes:
            if ch.after is not None:
                self.rows[ch.key] = copy.deepcopy(ch.after)
                self.row_ver[ch.key] = lsn
            else:
                self.rows.pop(ch.key, None)
                self.row_ver.pop(ch.key, None)
        self.log.append(commit)
        return commit

    def get(self, key: str) -> Optional[Row]:
        return self.rows.get(key)

    def snapshot(self) -> "Snapshot":
        """取当前已提交状态的一致快照，冻结在 LSN = committed_lsn。

        因为提交在 :meth:`_commit_txn` 内一次性应用，这里深拷贝得到的就是
        某个提交边界上的一致表映像；之后的提交不会改动快照。
        """
        s = Snapshot(
            snap_lsn=self.committed_lsn,
            rows={k: copy.deepcopy(v) for k, v in self.rows.items()},
            versions=dict(self.row_ver),
        )
        return s

    def commits_after(self, lsn: int) -> list[Commit]:
        """返回 lsn 之后的所有提交（lsn 为快照点 / 已消费游标）。"""
        return [c for c in self.log if c.lsn > lsn]

    def oracle_filtered(self, flt: Filter, until_lsn: Optional[int] = None) -> dict[str, Row]:
        """重放提交日志，得到 ``until_lsn`` 边界上过滤后的期望表（校验预言机）。"""
        return oracle_filtered(self.log, flt, until_lsn)


@dataclass
class Snapshot:
    """一致表快照：冻结在 snap_lsn 边界。"""

    snap_lsn: int
    rows: dict[str, Row]
    versions: dict[str, int]

    def matching_items(self, flt: Filter) -> list[tuple[str, Row, int]]:
        """按主键排序的、满足过滤条件的快照行 ``(key, image, ver)``。"""
        out = [
            (k, copy.deepcopy(row), self.versions.get(k, self.snap_lsn))
            for k, row in self.rows.items()
            if flt.match(row)
        ]
        out.sort(key=lambda x: x[0])
        return out


def oracle_filtered(log: list[Commit], flt: Filter, until_lsn: Optional[int] = None) -> dict[str, Row]:
    """从空表重放日志到 ``until_lsn``（None 表示最新），返回过滤视图。"""
    table: dict[str, Row] = {}
    for c in log:
        if until_lsn is not None and c.lsn > until_lsn:
            break
        for ch in c.changes:
            if ch.after is not None:
                table[ch.key] = copy.deepcopy(ch.after)
            else:
                table.pop(ch.key, None)
    return {k: copy.deepcopy(r) for k, r in table.items() if flt.match(r)}


def map_commit_to_events(commit: Commit, flt: Filter) -> list[ViewEvent]:
    """把一个提交的全部变更按过滤条件映射为有序视图事件（保持事务内顺序）。"""
    events: list[ViewEvent] = []
    for ch in commit.changes:
        ev = flt.classify(ch, commit.lsn, row_ver=commit.lsn)
        if ev is not None:
            events.append(ev)
    return events
