"""端到端场景：快照半路注入“一行移入、一行移出”事务 + 写后丢 ACK + 重接。

两种交付策略在**同一份脚本化工作负载**上运行：

- ``buffered``（缓存增量到快照结束）：快照行照常逐行复制交付；快照复制期间
  到达的提交日志只映射、缓存，等快照结束后按 LSN 顺序一次性回放。
- ``pointwise``（边复制边交付 / 点式交付）：快照逐行复制的同时立即投递日志
  增量；若某提交触及的快照键其基线尚未复制，先补投该键的快照基线
  （front-load），再投提交事件 —— 保证每键“基线先于增量”的因果序，
  配合接收端版本号幂等应用，交错投递也不会复活已撤回的行。

故障与重接（两种策略一致）：
  1. 竞争事务 RACE 在快照扫描到第 3/6 行时提交（``in`` 移入、``r04`` 移出）；
  2. 接收端持久化应用 RACE 批次后，其 ACK 被链路故障规则丢弃；
  3. 连接重置 → 新链路 Hello 上报磁盘进度 → 服务端重放旧会话未确认批次；
  4. 接收端凭 ``applied_lsn`` 幂等去重（不产生重行）并重新 ACK；
  5. 收尾后再做“从 state.json 重建订阅者”的持久化恢复检查与一次稳态重连。
"""
from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

from .audit import BoundaryCheck, audit_boundaries, audit_live_final, summarize_boundary_checks
from .metrics import Metrics
from .model import Filter, SourceDB
from .progress import DurableStateStore
from .receiver import Subscriber
from .server import ServerSession, SubscriptionManager
from .transport import FaultRule, Wire

#: 过滤条件：status == "active"（status 是可更新列）
FILTER_COLUMN = "status"
FILTER_VALUE = "active"

#: 快照初始匹配行 r01..r06；扫描到第 3 行（一半）时触发竞争事务
SNAPSHOT_KEYS = [f"r{i:02d}" for i in range(1, 7)]
RACE_SCAN_POS = 3
RACE_LSN = 3  # 两次种子提交占用 LSN 1..2，竞争事务即 LSN 3


@dataclass
class Workload:
    db: SourceDB
    flt: Filter
    base_lsn: int
    race_commit: Callable[[], Any]
    more1_commit: Callable[[], Any]
    more2_commit: Callable[[], Any]
    tail_commit: Callable[[], Any]
    expected_final_keys: set[str]


def build_workload() -> Workload:
    """构造确定性工作负载。

    种子（LSN 1-2）后快照点 S=2，匹配行 r01..r06 共 6 行；
    非匹配行 in/in2(status=pending)、in3(status=archived)。
    """
    db = SourceDB(name="orders")
    flt = Filter(FILTER_COLUMN, FILTER_VALUE)

    t = db.begin("seed-init: 6 active rows + 3 non-matching")
    for i, key in enumerate(SNAPSHOT_KEYS, start=1):
        t.insert(key, {"id": i, FILTER_COLUMN: FILTER_VALUE, "score": i})
    t.insert("in", {"id": 101, FILTER_COLUMN: "pending", "score": 0})
    t.insert("in2", {"id": 102, FILTER_COLUMN: "pending", "score": 0})
    t.insert("in3", {"id": 103, FILTER_COLUMN: "archived", "score": 0})
    t.commit()  # LSN 1

    t = db.begin("seed-tune: r01 score")
    t.update("r01", score=100)
    t.commit()  # LSN 2 == 快照基点 S
    base_lsn = db.committed_lsn
    assert base_lsn == 2

    def race_commit():
        """★ 快照半路：一个事务把一行移入条件、另一行移出条件。"""
        t = db.begin("MID-RACE: in move-in + r04 move-out")
        t.update("in", status="active", score=11)          # pending -> active：移入
        t.update("r04", status="archived", score=4)        # active -> archived：移出（撤回）
        return t.commit()

    def more1_commit():
        """扫描到 4/6：条件内更新 + 另一行移入。"""
        t = db.begin("MORE1: r02 update + in2 move-in")
        t.update("r02", score=200)                         # 仍在条件内：upsert 新镜像
        t.update("in2", status="active", score=12)        # 移入
        return t.commit()

    def more2_commit():
        """扫描到 5/6：物理删除一个匹配行 + 插入一个匹配行。"""
        t = db.begin("MORE2: delete r06 + insert fresh")
        t.delete("r06")                                    # 匹配行被删除：撤回
        t.insert("fresh", {"id": 201, "status": "active", "score": 7})
        return t.commit()

    def tail_commit():
        """快照结束后：再一次移出 + 一次移入 + 条件内更新。"""
        t = db.begin("TAIL: r03 move-out + in3 move-in + r01 update")
        t.update("r03", status="pending", score=3)         # 移出
        t.update("in3", status="active", score=13)         # 移入
        t.update("r01", score=101)                         # 条件内更新
        return t.commit()

    expected_final = {"r01", "r02", "r05", "in", "in2", "fresh", "in3"}
    return Workload(db, flt, base_lsn, race_commit, more1_commit, more2_commit, tail_commit, expected_final)


@dataclass
class RunResult:
    mode: str
    ok: bool
    failures: list[str] = field(default_factory=list)
    boundary_checks: list[BoundaryCheck] = field(default_factory=list)
    boundary_summary: dict[str, Any] = field(default_factory=dict)
    live_final: Optional[BoundaryCheck] = None
    metrics_summary: dict[str, Any] = field(default_factory=dict)
    timeline_csv: Optional[Path] = None
    state_path: Optional[Path] = None
    moments: dict[str, Any] = field(default_factory=dict)
    duplicate_batches: int = 0
    fault_dropped_acks: list[int] = field(default_factory=list)
    fault_reconnects: int = 0
    steady_resume_mode: Optional[str] = None
    restart_recovery_ok: bool = False
    delivered_at: dict[int, dict[str, Any]] = field(default_factory=dict)


class ScenarioRunner:
    def __init__(self, mode: str, runtime_dir: Path, timeline_dir: Optional[Path] = None):
        assert mode in ("buffered", "pointwise")
        self.mode = mode
        self.runtime_dir = Path(runtime_dir)
        self.timeline_dir = Path(timeline_dir) if timeline_dir else self.runtime_dir
        self.state_dir = self.runtime_dir / mode
        if self.state_dir.exists():
            shutil.rmtree(self.state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.state_dir / "state.json"

        self.wl = build_workload()
        self.db = self.wl.db
        self.flt = self.wl.flt
        self.sub_id = f"sub-{mode}"

        self.metrics = Metrics(mode)
        self.fault = FaultRule(drop_ack_lsn=RACE_LSN, drop_ack_max=1)
        self.wire = Wire(name=f"wire-{mode}-1", fault=self.fault)
        self.store = DurableStateStore(self.state_path)
        self.sub = Subscriber(self.sub_id, self.flt, self.store, self.wire.client)
        self.mgr = SubscriptionManager(self.db, self.flt, self.metrics)

        self.session: Optional[ServerSession] = None
        self.failures: list[str] = []
        self.moments: dict[str, Any] = {}
        self.fault_reconnects = 0
        self.delivered_at: dict[int, dict[str, Any]] = {}
        self._last_applied_lsn = 0
        self._scan_pos = 0
        self._held_events = 0
        self._open_initial_session()

    # ------------------------------------------------------------------ #
    # 基础辅助
    # ------------------------------------------------------------------ #
    def expect(self, cond: bool, name: str, detail: str = "") -> None:
        if not cond:
            msg = f"[{self.mode}] 断言失败 {name}: {detail}"
            self.failures.append(msg)
            raise AssertionError(msg)

    def _open_initial_session(self) -> None:
        self.sub.send_hello()  # 全新订阅者 -> Hello.progress=None
        hello = self.wire.server.recv()
        assert hello is not None and hello.sub_id == self.sub_id
        self.session = self.mgr.handle_hello(self.wire.server, hello)
        self.pump()
        assert self.session is not None
        self.expect(
            self.session.plan.snap_lsn == self.wl.base_lsn,
            "welcome-snapshot-lsn",
            f"snap_lsn={self.session.plan.snap_lsn}",
        )
        self.moments["welcome_mode"] = "bootstrap"
        self.moments["snapshot_total"] = len(self.session.plan.items)

    def pump(self) -> None:
        """把链路两侧消息处理到空闲（接收端应用+持久化+ACK，服务端收 ACK）。"""
        assert self.session is not None
        for _ in range(4):
            n_client = self.sub.poll()
            n_server = self.session.poll_acks()
            if n_client == 0 and n_server == 0 and not self.wire.to_client and not self.wire.to_server:
                break
        self._record_delivery()

    def _record_delivery(self) -> None:
        lsn = self.sub.progress.applied_lsn
        while self._last_applied_lsn < lsn:
            self._last_applied_lsn += 1
            self.delivered_at[self._last_applied_lsn] = {
                "step": self.metrics.step,
                "scan_pos": self._scan_pos,
                "mode": self.mode,
            }

    def sample(self, phase: str, held: int = 0, scan_pos: int = 0) -> None:
        self.metrics.sample(
            phase=phase,
            strategy_held=held,
            unacked_events=self.session.unacked_event_count() if self.session else 0,
            wire_events=self.wire.pending_event_count(),
            applied_lsn=self.sub.progress.applied_lsn,
            snap_applied=len(self.sub.progress.snapshot_applied),
            scan_pos=scan_pos,
        )

    def reconnect_after_ack_loss(self, reason: str) -> None:
        """模拟连接重置 + 凭持久进度重连 + 重放旧会话未确认批次。"""
        old = self.session
        self.moments["ack_dropped"] = list(self.fault.dropped_acks)
        self.expect(self.fault.dropped_acks == [RACE_LSN], "ack-lost-on-race",
                    f"dropped={self.fault.dropped_acks}")
        self.expect(self.sub.progress.applied_lsn == RACE_LSN, "receiver-durable-at-race",
                    f"applied_lsn={self.sub.progress.applied_lsn}")
        self.expect(RACE_LSN in old.unacked_batches, "race-still-unacked-server-side",
                    f"unacked={list(old.unacked_batches)}")

        self.metrics.incr("fault_reconnect")
        self.sample(f"before-reconnect:{reason}", held=self._current_held())
        old_wire = self.wire
        old_wire.reset()  # 连接重置：丢弃残留链路消息
        self.wire = Wire(name=f"wire-{self.mode}-reconnect", fault=self.fault)
        self.sub.set_link(self.wire.client)

        # 重连 Hello 携带磁盘上的持久进度
        self.sub.send_hello()
        hello = self.wire.server.recv()
        self.expect(hello is not None, "reconnect-hello-received", "")
        self.session = self.mgr.handle_hello(self.wire.server, hello)  # type: ignore[arg-type]

        # 服务端重放旧连接上未获 ACK 的 RACE 批次（at-least-once）
        replayed = list(old.unacked_batches.values())
        self.moments["replayed_batch_lsns"] = [b.lsn for b in replayed]
        for b in replayed:
            self.session.replay_batch(b)
        self.pump()
        self.moments["reconnect_welcome_mode"] = (
            self.sub.handled_welcome.mode if self.sub.handled_welcome else None
        )

        self.fault_reconnects += 1
        self.moments["duplicate_batches_after_replay"] = self.sub.duplicate_batches
        self.expect(self.sub.duplicate_batches == 1, "exactly-one-dedup",
                    f"dup={self.sub.duplicate_batches}")
        self.expect(self.sub.progress.applied_lsn == RACE_LSN, "cursor-unchanged-after-dedup",
                    f"applied={self.sub.progress.applied_lsn}")
        self.expect(RACE_LSN not in self.session.unacked_batches, "replayed-ack-cleared",
                    f"unacked={list(self.session.unacked_batches)}")
        self.sample(f"after-reconnect:{reason}", held=self._current_held())

    def _current_held(self) -> int:
        return getattr(self, "_held_events", 0)

    @staticmethod
    def _buffer_event_count(batches: list) -> int:
        return sum(len(b.events) for b in batches)

    # ------------------------------------------------------------------ #
    # 两种策略主循环
    # ------------------------------------------------------------------ #
    def run(self) -> RunResult:
        if self.mode == "buffered":
            self._run_buffered()
        else:
            self._run_pointwise()
        return self._finalize()

    def _run_buffered(self) -> None:
        """缓存增量到快照结束：快照逐行交付；日志提交进缓冲区，结束后回放。"""
        self._held_events = 0
        buf: list = []  # list[CommitBatch]
        collect_lsn = self.wl.base_lsn
        max_buf = 0
        self._scan_pos = 0
        hook_txns = {
            RACE_SCAN_POS: ("race", self.wl.race_commit),
            4: ("more1", self.wl.more1_commit),
            5: ("more2", self.wl.more2_commit),
        }
        fault_done = False

        for pos, item in enumerate(self.session.plan.items, start=1):
            self.session.send_snap_item(item)
            self.pump()
            self._scan_pos = pos
            held_now = self._buffer_event_count(buf)
            self.sample(f"snapshot-row-{pos}", held=held_now, scan_pos=pos)

            if pos in hook_txns:
                name, txn_fn = hook_txns[pos]
                commit = txn_fn()
                # 收集快照点之后所有新提交 → 映射为批次放入缓冲区（不投递）
                for c in self.db.commits_after(collect_lsn):
                    if c.lsn <= collect_lsn:
                        continue
                    batch = self.session.make_batch(c)
                    buf.append(batch)
                    collect_lsn = c.lsn
                self._held_events = self._buffer_event_count(buf)
                max_buf = max(max_buf, self._held_events)
                self.moments[f"buffer_after_{name}"] = {
                    "scan_pos": pos,
                    "batches": [b.lsn for b in buf],
                    "events": self._held_events,
                }
                self.sample(f"hook-{name}-buffered", held=self._held_events, scan_pos=pos)

                if name == "race":
                    # 竞争事务此刻只在缓冲区里，接收端只收到前 3 行快照（r01..r03），
                    # 竞争的移入/移出事件都尚未应用 —— 这正是“缓存增量到快照结束”。
                    self.moments["buffered_race_not_delivered_at_half"] = {
                        "receiver_table_keys": sorted(self.sub.table.keys()),
                        "buffer_lsns": [b.lsn for b in buf],
                    }
                    self.expect(
                        sorted(self.sub.table.keys()) == ["r01", "r02", "r03"]
                        and "in" not in self.sub.table,
                        "buffered-mode-race-still-pending",
                        f"table={sorted(self.sub.table.keys())}",
                    )

        # 快照复制与交付完成
        self.session.send_snapshot_end()
        self.pump()
        self.expect(self.sub.progress.snapshot_done, "buffered-snapshot-done", "")
        self.moments["snapshot_base_table"] = sorted(self.sub.table.keys())
        self.expect(set(self.sub.table.keys()) == set(SNAPSHOT_KEYS), "buffered-snapshot-view",
                    f"keys={sorted(self.sub.table.keys())}")
        self.sample("snapshot-end", held=self._buffer_event_count(buf), scan_pos=6)

        # 按 LSN 顺序回放缓存增量
        for batch in buf:
            remaining = self._buffer_event_count([b for b in buf if b.lsn > batch.lsn])
            self.session.send_prepared(batch)
            self.pump()
            self._held_events = remaining
            self.sample(f"flush-commit-{batch.lsn}", held=remaining, scan_pos=6)

            if not fault_done and batch.lsn == RACE_LSN and self.fault.dropped_acks:
                self.reconnect_after_ack_loss("race-ack-lost")
                fault_done = True
                self._held_events = self._buffer_event_count([b for b in buf if b.lsn > RACE_LSN])

        self.expect(fault_done, "buffered-fault-reconnect-executed", "")
        self.moments["buffer_peak_events"] = max_buf

        # 快照结束后的尾部提交：直接续接日志
        tail = self.wl.tail_commit()
        self.session.dispatch_commit(tail)
        self.pump()
        self.sample("tail-commit", held=0, scan_pos=6)
        self._drain()

    def _run_pointwise(self) -> None:
        """边复制边交付：快照扫描与日志增量合并，按需前补基线。"""
        self._held_events = 0
        self._scan_pos = 0
        log_cursor = self.wl.base_lsn
        fired_hooks: set[int] = set()
        hook_txns = {
            RACE_SCAN_POS: ("race", self.wl.race_commit),
            4: ("more1", self.wl.more1_commit),
            5: ("more2", self.wl.more2_commit),
        }
        fault_done = False
        n_items = len(self.session.plan.items)

        def dispatch_new_logs() -> None:
            """立即投递所有新提交；每个提交先为未复制的快照键前补基线。"""
            nonlocal log_cursor
            for c in self.db.commits_after(log_cursor):
                if c.lsn <= log_cursor:
                    continue
                for ch in c.changes:
                    pit = self.session.plan.item_by_key(ch.key)
                    if pit is not None and pit.key not in self.session.sent_snap_keys:
                        self.session.send_snap_item(pit)  # 前补基线（因果序）
                        self.pump()
                self.session.dispatch_commit(c)
                self.pump()
                log_cursor = c.lsn

        while self._scan_pos < n_items:
            # 顺序扫描器跳过已被前补发送的位置
            while self._scan_pos < n_items and self.session.plan.items[self._scan_pos].key in self.session.sent_snap_keys:
                self._scan_pos += 1
            if self._scan_pos >= n_items:
                break
            item = self.session.plan.items[self._scan_pos]
            self.session.send_snap_item(item)
            self.pump()
            self._scan_pos += 1
            self.sample(f"copy-{self._scan_pos}-{item.key}", held=0, scan_pos=self._scan_pos)

            due = [h for h in sorted(hook_txns) if h <= self._scan_pos and h not in fired_hooks]
            for h in due:
                name, txn_fn = hook_txns[h]
                fired_hooks.add(h)
                commit = txn_fn()
                dispatch_new_logs()
                self.sample(f"hook-{name}-pointwise", held=0, scan_pos=self._scan_pos)

                if name == "race":
                    # ★ 竞争时刻的实时接收端状态：r04 基线已前补并被撤回；
                    #   r05/r06 基线尚未复制，故不在表中 —— 交错但因果正确。
                    keys = sorted(self.sub.table.keys())
                    self.moments["pointwise_race_moment_table"] = keys
                    self.moments["pointwise_race_moment_snap_applied"] = list(
                        self.sub.progress.snapshot_applied
                    )
                    self.expect(
                        "in" in self.sub.table and self.sub.table["in"]["status"] == "active",
                        "pointwise-race-in-delivered", f"table={keys}",
                    )
                    self.expect(
                        "r04" not in self.sub.table,
                        "pointwise-race-out-withdrawn-before-baseline-resurrect",
                        f"table={keys}",
                    )
                    self.expect(
                        "r05" not in self.sub.table and "r06" not in self.sub.table,
                        "pointwise-not-yet-copied-absent", f"table={keys}",
                    )
                    self.expect(
                        set(self.sub.progress.snapshot_applied) == {"r01", "r02", "r03", "r04"},
                        "pointwise-frontload-set",
                        f"applied={sorted(self.sub.progress.snapshot_applied)}",
                    )
                    self.expect(self.fault.dropped_acks == [RACE_LSN], "ack-dropped-at-race",
                                f"dropped={self.fault.dropped_acks}")
                    self.reconnect_after_ack_loss("race-ack-lost")
                    fault_done = True

        self.expect(fault_done, "pointwise-fault-reconnect-executed", "")

        # 扫描器走完（可能仍有前补/跳过），确认所有快照基线都已发送
        missing_snap = [it.key for it in self.session.plan.items if it.key not in self.session.sent_snap_keys]
        self.expect(not missing_snap, "pointwise-all-snapshot-sent", f"missing={missing_snap}")
        self.session.send_snapshot_end()
        self.pump()
        self.expect(self.sub.progress.snapshot_done, "pointwise-snapshot-done", "")
        self.sample("snapshot-end", held=0, scan_pos=6)

        tail = self.wl.tail_commit()
        self.session.dispatch_commit(tail)
        self.pump()
        self.sample("tail-commit", held=0, scan_pos=6)
        self._drain()

    def _drain(self) -> None:
        for _ in range(8):
            before = (len(self.wire.to_client), len(self.wire.to_server),
                     self.sub.progress.applied_lsn)
            self.pump()
            after = (len(self.wire.to_client), len(self.wire.to_server),
                     self.sub.progress.applied_lsn)
            if before == after and not self.wire.to_client and not self.wire.to_server:
                break

    # ------------------------------------------------------------------ #
    # 收尾：持久化恢复检查 + 稳态重连 + 审计
    # ------------------------------------------------------------------ #
    def _finalize(self) -> RunResult:
        # 1) 从磁盘 state.json 重建订阅者（真实“进程重启”式恢复读取）
        sub2 = Subscriber.recover(self.sub_id, self.flt, str(self.state_path), link=None)
        restart_ok = (
            sub2.table == self.sub.table
            and sub2.progress.applied_lsn == self.sub.progress.applied_lsn
            and sub2.progress.snapshot_done is True
            and sub2.store.exists()
        )
        self.moments["restart_recovered_keys"] = sorted(sub2.table.keys())
        self.expect(restart_ok, "durable-restart-recovery",
                    f"disk_lsn={sub2.progress.applied_lsn} mem_lsn={self.sub.progress.applied_lsn}")

        # 2) 稳态重连：完整游标上报，服务端应判定 tail 模式且无重放
        before_table = dict(self.sub.table)
        old = self.session
        assert old is not None
        self.wire = Wire(name=f"wire-{self.mode}-steady", fault=FaultRule())
        self.sub.set_link(self.wire.client)
        self.sub.send_hello()
        hello = self.wire.server.recv()
        self.session = self.mgr.handle_hello(self.wire.server, hello)  # type: ignore[arg-type]
        replayed = [b.lsn for b in old.unacked_batches.values()]
        self.pump()
        steady_mode = self.sub.handled_welcome.mode if self.sub.handled_welcome else None
        self.expect(steady_mode == "tail", "steady-reconnect-tail-mode", f"mode={steady_mode}")
        self.expect(replayed == [], "steady-reconnect-no-replay", f"unacked={replayed}")
        self.expect(self.sub.table == before_table, "steady-reconnect-no-mutation", "")
        self.moments["steady_resume_mode"] = steady_mode

        # 3) 审计
        live_final = audit_live_final(self.sub, self.db, self.flt)
        checks = audit_boundaries(self.sub, self.db, self.flt, self.wl.base_lsn)
        summary = summarize_boundary_checks(checks)

        self.expect(live_final.ok, "final-table-exact", live_final.diff.as_dict().__str__())
        self.expect(summary["failed"] == 0, "all-boundaries-clean",
                    f"failures={summary['failures']}")
        self.expect(set(self.sub.table.keys()) == self.wl.expected_final_keys,
                    "workload-expected-final-set",
                    f"actual={sorted(self.sub.table.keys())} expected={sorted(self.wl.expected_final_keys)}")

        # 时间线 CSV
        csv_path = self.timeline_dir / f"timeline-{self.mode}.csv"
        self.metrics.write_csv(csv_path)

        ok = not self.failures and live_final.ok and summary["failed"] == 0
        return RunResult(
            mode=self.mode,
            ok=ok,
            failures=list(self.failures),
            boundary_checks=checks,
            boundary_summary=summary,
            live_final=live_final,
            metrics_summary=self.metrics.summary(),
            timeline_csv=csv_path,
            state_path=self.state_path,
            moments=self.moments,
            duplicate_batches=self.sub.duplicate_batches,
            fault_dropped_acks=list(self.fault.dropped_acks),
            fault_reconnects=self.fault_reconnects,
            steady_resume_mode=steady_mode,
            restart_recovery_ok=restart_ok,
            delivered_at={k: dict(v) for k, v in self.delivered_at.items()},
        )
