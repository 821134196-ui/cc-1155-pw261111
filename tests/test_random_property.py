"""随机化属性测试：任意快照/增量交错顺序 + 任意批次重投下，
接收端最终表与每个提交边界都必须与预言机一致，且不产生重行。"""
import random
import tempfile
import unittest
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from cdc_sub.audit import audit_boundaries, audit_live_final, summarize_boundary_checks
from cdc_sub.model import Filter, SourceDB, map_commit_to_events
from cdc_sub.progress import DurableStateStore
from cdc_sub.receiver import Subscriber
from cdc_sub.transport import CommitBatch, SnapshotChunk, SnapItem


def build_random_workload(seed: int):
    rng = random.Random(seed)
    db = SourceDB("rand")
    flt = Filter("status", "active")

    keys = [f"k{i:02d}" for i in range(15)]
    t = db.begin("seed")
    for i, k in enumerate(keys):
        # 前 6 个强制 active，保证快照非空；其余随机
        status = "active" if i < 6 else rng.choice(["active", "pending", "archived"])
        t.insert(k, {"status": status, "n": rng.randint(0, 9)})
    t.commit()  # LSN 1
    S = db.committed_lsn

    snap = db.snapshot()  # 订阅引导点：冻结在 S
    snap_items = snap.matching_items(flt)

    existing = set(keys)
    new_seq = 0
    for step in range(40):
        t = db.begin(f"rand-{step}")
        for _ in range(rng.randint(1, 5)):
            op = rng.random()
            if op < 0.55 and existing:
                k = rng.choice(sorted(existing))
                t.update(k, status=rng.choice(["active", "pending", "archived"]),
                        n=rng.randint(0, 99))
            elif op < 0.85 and existing:
                k = rng.choice(sorted(existing))
                t.delete(k)
                existing.discard(k)
            else:
                new_seq += 1
                k = f"new{new_seq:02d}"
                t.insert(k, {"status": rng.choice(["active", "pending"]), "n": new_seq})
                existing.add(k)
        t.commit()

    batches = []
    for c in db.log[S:]:
        batches.append(CommitBatch(c.lsn, c.txn_id, map_commit_to_events(c, flt)))
    return db, flt, S, snap_items, batches, rng


class TestRandomizedProperties(unittest.TestCase):
    def test_interleaving_and_redelivery_across_seeds(self):
        for seed in range(6):
            with self.subTest(seed=seed):
                db, flt, S, snap_items, batches, rng = build_random_workload(1000 + seed)
                with tempfile.TemporaryDirectory() as d:
                    sub = Subscriber(f"rand-{seed}", flt, DurableStateStore(Path(d) / "s.json"),
                                    link=None)

                    # 先发第一个快照块，把日志游标起点抬到 S（与真实协议一致）
                    first = snap_items[0]
                    sub._handle_snapshot_chunk(
                        SnapshotChunk(S, [SnapItem(first[0], first[1], first[2], 0)])
                    )
                    remaining = snap_items[1:]
                    rng.shuffle(remaining)

                    # 提交批次严格按 LSN 顺序投递；快照块随机穿插
                    past_batches = []
                    for b in batches:
                        # 投递前随机补 0..2 个（乱序的）快照基线
                        for _ in range(rng.randint(0, 2)):
                            if remaining:
                                k, row, ver = remaining.pop()
                                sub._handle_snapshot_chunk(
                                    SnapshotChunk(S, [SnapItem(k, row, ver, -1)])
                                )
                        sub._handle_commit_batch(b)
                        past_batches.append(b)
                        # 写后丢确认 → 立即重投同一批
                        if rng.random() < 0.5:
                            sub._handle_commit_batch(b)
                        # 偶尔重投更早的未确认批次
                        if past_batches and rng.random() < 0.2:
                            sub._handle_commit_batch(rng.choice(past_batches))

                    # 剩余快照基线全部送达
                    for k, row, ver in remaining:
                        sub._handle_snapshot_chunk(
                            SnapshotChunk(S, [SnapItem(k, row, ver, -1)])
                        )

                    # 最终实时表必须等于预言机
                    final = audit_live_final(sub, db, flt)
                    self.assertTrue(final.ok, msg=f"seed={seed} final diff={final.diff.as_dict()}")

                    # 每个提交边界（含快照基点）审计全部通过
                    checks = audit_boundaries(sub, db, flt, S)
                    summary = summarize_boundary_checks(checks)
                    self.assertEqual(summary["failed"], 0,
                                     msg=f"seed={seed} failures={summary['failures']}")
                    # 至少发生过若干次去重
                    self.assertGreaterEqual(sub.duplicate_batches, 1)
                    # 键控表中实际行数与期望一致，且无缺失/多余
                    self.assertEqual(len(sub.table), final.diff.expected_count)


if __name__ == "__main__":
    unittest.main()
