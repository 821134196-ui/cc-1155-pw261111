import json
import tempfile
import unittest
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from cdc_sub.model import Filter, ViewEvent, WITHDRAW, UPSERT
from cdc_sub.progress import DurableStateStore, Progress
from cdc_sub.receiver import Subscriber
from cdc_sub.transport import Ack, CommitBatch, FaultRule, SnapshotChunk, SnapItem, Wire


class TestProgressStore(unittest.TestCase):
    def test_atomic_roundtrip(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "nested" / "state.json"
            store = DurableStateStore(path)
            self.assertIsNone(store.load())
            p = Progress(sub_id="s1", snapshot_lsn=2, snapshot_total=2,
                         snapshot_applied=["a", "b"], applied_lsn=4)
            store.save(p, {"a": {"status": "active"}}, {"a": 1})
            data = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(data["progress"]["applied_lsn"], 4)
            self.assertEqual(data["table"]["a"]["status"], "active")

            store2 = DurableStateStore(path)
            p2 = store2.load_progress("s1")
            self.assertEqual(p2.snapshot_applied, ["a", "b"])
            self.assertEqual(p2.applied_lsn, 4)
            # 错误订阅者不能读别人的进度
            with self.assertRaises(ValueError):
                store2.load_progress("other")


class TestSubscriberIdempotency(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "state.json"
        self.flt = Filter("status", "active")
        self.sub = Subscriber("s", self.flt, DurableStateStore(self.path), link=None)
        # 模拟快照基点 S=2：先到一个快照块，把游标抬到 2
        self.sub._handle_snapshot_chunk(
            SnapshotChunk(2, [SnapItem("r04", {"status": "active", "score": 1}, 1, 3)])
        )

    def tearDown(self):
        self.tmp.cleanup()

    def _race_batch(self):
        return CommitBatch(3, "txn-race", [
            ViewEvent(UPSERT, "in", {"status": "active"}, 3, 3),
            ViewEvent(WITHDRAW, "r04", None, 3, 3),
        ])

    def test_apply_then_redeliver_is_idempotent(self):
        batch = self._race_batch()
        self.sub._handle_commit_batch(batch)
        self.assertEqual(self.sub.progress.applied_lsn, 3)
        self.assertNotIn("r04", self.sub.table)  # 移出条件 -> 撤回
        self.assertIn("in", self.sub.table)

        # ACK 丢失后服务端重投同一批次
        self.sub._handle_commit_batch(batch)
        self.assertEqual(self.sub.duplicate_batches, 1)
        self.assertEqual(self.sub.progress.applied_lsn, 3)
        self.assertNotIn("r04", self.sub.table)
        self.assertEqual(len(self.sub.table), 1)  # 没有重行

        # 磁盘上的持久进度也记录了去重计数
        data = json.loads(self.path.read_text(encoding="utf-8"))
        self.assertEqual(data["progress"]["duplicate_batches"], 1)
        self.assertEqual(data["progress"]["applied_lsn"], 3)

    def test_stale_baseline_cannot_resurrect_withdrawn_row(self):
        self.sub._handle_commit_batch(self._race_batch())  # r04 被撤回，vmap[r04]=3
        # 一个迟到的旧版本快照基线（ver=1）试图重新写入 active 镜像
        self.sub._apply_versioned("r04", {"status": "active"}, 1, UPSERT)
        self.assertNotIn("r04", self.sub.table)
        # 新版本 upsert 可以重新进入
        self.sub._apply_versioned("r04", {"status": "active"}, 7, UPSERT)
        self.assertIn("r04", self.sub.table)
        self.assertEqual(self.sub.table["r04"]["status"], "active")

    def test_recover_from_disk(self):
        self.sub._handle_commit_batch(self._race_batch())
        recovered = Subscriber.recover("s", self.flt, str(self.path), link=None)
        self.assertEqual(recovered.table, self.sub.table)
        self.assertEqual(recovered.progress.applied_lsn, 3)
        self.assertEqual(recovered.duplicate_batches, 0)  # 计数来自进度文件


class TestWireFault(unittest.TestCase):
    def test_ack_drop_once_then_deliver(self):
        wire = Wire(fault=FaultRule(drop_ack_lsn=3))
        ack3 = Ack(ack_lsn=3, snapshot_done=False, snapshot_applied=[])
        wire.client.send(ack3)
        self.assertEqual(len(wire.dropped_messages), 1)
        self.assertEqual(len(wire.to_server), 0)
        # 重传的 ACK（故障规则只丢一次）正常到达
        wire.client.send(ack3)
        self.assertEqual(len(wire.to_server), 1)
        self.assertIs(wire.server.recv(), ack3)

    def test_reset_clears_queues(self):
        wire = Wire()
        wire.client.send(Ack(2, True, ["a"]))
        wire.server.send(SnapshotChunk(2, []))
        self.assertEqual(wire.qdepth(), 2)
        wire.reset()
        self.assertEqual(wire.qdepth(), 0)
        self.assertEqual(wire.reset_count, 1)


if __name__ == "__main__":
    unittest.main()
