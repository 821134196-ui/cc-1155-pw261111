import unittest

from _bootstrap import ROOT  # noqa: F401  (保证 sys.path)
from cdc_sub.model import Filter, SourceDB, map_commit_to_events, oracle_filtered


class TestModel(unittest.TestCase):
    def setUp(self):
        self.db = SourceDB("t")
        self.flt = Filter("status", "active")

    def test_filter_classification_all_transitions(self):
        t = self.db.begin("seed")
        t.insert("a", {"status": "active"})
        t.insert("b", {"status": "pending"})
        t.insert("c", {"status": "archived"})
        t.commit()  # L1

        t = self.db.begin("moves")
        t.update("a", score=1)          # 条件内更新 -> upsert
        t.update("b", status="active")  # 移入 -> upsert
        t.update("c", status="pending") # 原本就不匹配 -> 无事件
        t.update("d_missing", status="x") if False else None
        t.commit()  # L2

        t = self.db.begin("out")
        t.update("a", status="archived")  # 移出 -> withdraw
        t.delete("b")                     # 删除匹配行 -> withdraw
        t.commit()  # L3

        c1, c2, c3 = self.db.log
        e1 = map_commit_to_events(c1, self.flt)
        self.assertEqual({(e.kind, e.key) for e in e1}, {("upsert", "a")})

        e2 = {e.key: e for e in map_commit_to_events(c2, self.flt)}
        self.assertEqual(e2["a"].kind, "upsert")
        self.assertEqual(e2["a"].image["score"], 1)
        self.assertEqual(e2["b"].kind, "upsert")
        self.assertEqual(e2["b"].image["status"], "active")
        self.assertNotIn("c", e2)  # 不匹配行之间的迁移不可见

        e3 = {e.key: e for e in map_commit_to_events(c3, self.flt)}
        self.assertEqual(e3["a"].kind, "withdraw")
        self.assertIsNone(e3["a"].image)
        self.assertEqual(e3["b"].kind, "withdraw")

    def test_snapshot_is_consistent_and_frozen(self):
        t = self.db.begin()
        t.insert("a", {"status": "active", "v": 1})
        t.commit()  # L1
        snap = self.db.snapshot()
        self.assertEqual(snap.snap_lsn, 1)
        self.assertEqual(snap.rows["a"]["v"], 1)

        t = self.db.begin()
        t.update("a", v=2)
        t.commit()  # L2

        # 旧快照不受后续提交影响
        self.assertEqual(snap.rows["a"]["v"], 1)
        self.assertEqual(snap.snap_lsn, 1)
        # 新快照看到新状态
        self.assertEqual(self.db.snapshot().rows["a"]["v"], 2)

    def test_txn_coalesces_same_key(self):
        t = self.db.begin()
        t.insert("k", {"status": "active", "n": 0})
        t.commit()
        t = self.db.begin("multi-update")
        t.update("k", n=1)
        t.update("k", n=2)
        t.update("k", status="pending")
        c = t.commit()
        self.assertEqual(len(c.changes), 1)  # 同键合并为一条
        self.assertEqual(c.changes[0].before["n"], 0)
        self.assertEqual(c.changes[0].after["n"], 2)
        self.assertEqual(c.changes[0].after["status"], "pending")
        self.assertEqual(self.db.committed_lsn, 2)

    def test_oracle_boundaries(self):
        t = self.db.begin()
        t.insert("a", {"status": "active"})
        t.insert("b", {"status": "pending"})
        t.commit()  # L1
        t = self.db.begin()
        t.update("b", status="active")
        t.update("a", status="archived")
        t.commit()  # L2
        self.assertEqual(set(oracle_filtered(self.db.log, self.flt, 1)), {"a"})
        self.assertEqual(set(oracle_filtered(self.db.log, self.flt, 2)), {"b"})
        self.assertEqual(set(oracle_filtered(self.db.log, self.flt)), {"b"})


if __name__ == "__main__":
    unittest.main()
