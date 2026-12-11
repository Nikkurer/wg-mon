import tempfile
import unittest
from pathlib import Path

from wg_mon.store import DAY, HOUR, Store

START = 20000 * DAY


class StoreTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "traffic.sqlite3"
        self.store = Store(self.path)

    def record(self, offset, peers):
        self.store.record(START + offset, ("wg0", "server", peers))

    def report(self, offset, key="old", bucket=HOUR, period="all"):
        return self.store.report(key, period, bucket, START + offset)

    def test_initial_restart_and_duplicate(self):
        self.record(0, {"old": (120, 50)})
        self.record(60, {"old": (150, 52)})
        self.store = Store(self.path)
        self.record(60, {"old": (150, 52)})
        self.record(120, {"old": (152, 71)})
        report = self.report(120)
        self.assertEqual(report["initial"], {"rx": 120, "tx": 50})
        self.assertEqual(report["totals"], {"rx": 32, "tx": 21})
        self.assertTrue(report["complete"])

    def test_failed_poll_rediscovery_and_reset(self):
        self.record(0, {"old": (100, 200)})
        self.store.record(START + 60, None)
        self.assertIn("poll_gap", self.report(60)["flags"])
        self.record(120, {"old": (130, 270)})
        report = self.report(120)
        self.assertEqual(report["totals"], {"rx": 30, "tx": 70})
        self.assertIsNone(report["series"][0]["rx"])
        self.record(180, {"old": (3, 5)})
        self.assertEqual(self.report(180)["totals"], {"rx": 33, "tx": 75})
        self.record(240, {})
        self.record(300, {"old": (90, 100)})
        report = self.report(300)
        self.assertEqual(report["totals"], {"rx": 33, "tx": 75})
        self.assertIn("peer_missing", report["flags"])

    def test_rollup_idempotent_and_retains_uncertainty(self):
        self.record(0, {"old": (100, 50)})
        self.record(60, {"old": (150, 70)})
        self.record(180, {"old": (200, 100)})
        for days in (8, 8, 92, 92):
            with self.subTest(days=days):
                self.store.compact(START + days * DAY)
                report = self.report(days * DAY, bucket=DAY)
                self.assertEqual(report["totals"], {"rx": 100, "tx": 50})
                self.assertEqual(report["series"][0]["rx"], 50)
                self.assertIn("poll_gap", report["series"][0]["flags"])

    def test_confirmed_rotation_preserves_identity(self):
        self.record(0, {"old": (100, 200)})
        self.record(60, {"old": (110, 220)})
        original = self.report(60)["client_id"]
        self.record(120, {"new": (7, 8)})
        self.record(180, {"new": (27, 38)})
        self.assertEqual(self.store.confirm_rotation("old", "new"), original)
        self.assertEqual(self.store.confirm_rotation("old", "new"), original)
        report = self.report(180, key="new")
        self.assertEqual(report["client_id"], original)
        self.assertEqual(report["totals"], {"rx": 37, "tx": 58})
        self.assertIn("rotation", report["flags"])

    def test_gap_crossing_period_start_is_not_charged(self):
        self.record(0, {"old": (100, 100)})
        self.record(DAY + 60, {"old": (200, 200)})
        report = self.report(DAY + 60, period="24h")
        self.assertEqual(report["totals"], {"rx": 0, "tx": 0})
        self.assertFalse(report["uncertain_intervals"][0]["included_in_total"])
