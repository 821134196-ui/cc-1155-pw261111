import tempfile
import unittest
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from cdc_sub.cli import run as cli_run
from cdc_sub.scenario import RACE_LSN, ScenarioRunner


class TestScenarioBothStrategies(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.runtime = self.root / "runtime"
        self.reports = self.root / "reports"
        self.reports.mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def run_mode(self, mode):
        runner = ScenarioRunner(mode, self.runtime, timeline_dir=self.reports)
        result = runner.run()
        return runner, result

    def test_both_strategies_full_guarantees(self):
        results = {}
        for mode in ("buffered", "pointwise"):
            with self.subTest(mode=mode):
                runner, r = self.run_mode(mode)
                results[mode] = r
                self.assertTrue(r.ok, msg=f"{mode} failures={r.failures} "
                                          f"boundary={r.boundary_summary['failures']}")
                self.assertEqual(r.boundary_summary["failed"], 0)
                self.assertEqual(r.boundary_summary["boundaries_checked"], 5)  # S=2 + LSN3..6
                self.assertTrue(r.live_final.ok)
                self.assertEqual(
                    set(runner.sub.table.keys()),
                    {"r01", "r02", "r05", "in", "in2", "fresh", "in3"},
                )
                self.assertEqual(r.duplicate_batches, 1)  # RACE 重放被幂等去重一次
                self.assertEqual(r.fault_dropped_acks, [RACE_LSN])
                self.assertEqual(r.fault_reconnects, 1)
                self.assertTrue(r.restart_recovery_ok)
                self.assertEqual(r.steady_resume_mode, "tail")
                self.assertTrue((r.state_path).exists())
                self.assertTrue(r.timeline_csv.exists())

        # 核心对比：点式策略侧缓存峰值必须远小于缓冲策略
        b = results["buffered"].metrics_summary["peak_strategy_held_events"]
        p = results["pointwise"].metrics_summary["peak_strategy_held_events"]
        self.assertEqual(b, 6)
        self.assertEqual(p, 0)
        self.assertLess(p, b)

        # 竞争增量到达时机：缓冲模式在快照扫描完(6)后才应用 LSN3；
        # 点式在扫描到 3（半路）时即应用
        self.assertEqual(results["buffered"].delivered_at[3]["scan_pos"], 6)
        self.assertEqual(results["pointwise"].delivered_at[3]["scan_pos"], 3)

    def test_cli_entrypoint_exit_zero_and_artifacts(self):
        rc = cli_run([
            "--runtime-dir", str(self.runtime / "cli"),
            "--reports-dir", str(self.reports / "cli"),
        ])
        self.assertEqual(rc, 0)
        self.assertTrue((self.reports / "cli" / "report.md").exists())
        self.assertTrue((self.reports / "cli" / "result.json").exists())
        self.assertTrue((self.reports / "cli" / "timeline-buffered.csv").exists())
        self.assertTrue((self.reports / "cli" / "timeline-pointwise.csv").exists())


if __name__ == "__main__":
    unittest.main()
