import datetime as dt
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fund_flow import collector
from fund_flow.store import FlowStore

NOW = dt.datetime(2026, 12, 29, 15, 30, tzinfo=collector.CHINA)
TIMESTAMP = int(NOW.timestamp())


def row(code, net, *, stamp=TIMESTAMP):
    return {"f12": code, "f14": "公司" + code, "f2": "12.35", "f3": "1.2", "f62": net, "f184": "2.5", "f124": stamp}


class Provider:
    version = "1"

    def __init__(self, fail=None):
        self.fail = fail
        self.calls = []
        self.data = {
            "SSE": [row("600001", "100.001"), row("600002", "-9"), row("600003", "0")],
            "SZSE": [row("000001", "8"), row("300001", "-3")],
            "BSE": [row("920001", "7"), row("830001", "-2")],
        }

    def calendar(self):
        return ["2026-12-28", "2026-12-29", "2026-12-30"]

    def page(self, market, page):
        self.calls.append((market, page))
        if self.fail == (market, page):
            raise ConnectionError("连接中断")
        rows = self.data[market]
        start = (page - 1) * collector.PAGE_SIZE
        return len(rows), rows[start : start + collector.PAGE_SIZE]


class FundFlowCollectorTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="fund-flow-")
        self.root = Path(self.tmp.name)
        self.store = FlowStore(self.root)
        self.page_size = patch.object(collector, "PAGE_SIZE", 2)
        self.page_size.start()

    def tearDown(self):
        self.page_size.stop()
        self.store.db.close()
        self.tmp.cleanup()

    def collect(self, provider, **kwargs):
        return collector.collect(self.store, provider, clock=lambda: NOW, delay=0, **kwargs)

    def test_post_close_snapshot_covers_three_markets_and_survives_restart(self):
        result = self.collect(Provider())
        self.assertEqual((result["status"], result["coverage"], result["records"]), ("available", "unverified", 7))
        snapshot = self.store.db.execute("SELECT * FROM snapshots WHERE snapshot_id=?", (result["snapshotId"],)).fetchone()
        rows = json.loads(snapshot["payload"])
        self.assertEqual({item["exchange"] for item in rows}, {"SSE", "SZSE", "BSE"})
        self.assertEqual(next(item["mainNet"] for item in rows if item["code"] == "600003"), "0")
        self.assertEqual(next(item["mainNet"] for item in rows if item["code"] == "600001"), "100.001")
        with FlowStore(self.root, readonly=True) as reopened:
            self.assertEqual(reopened.db.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0], 1)
            self.assertIn("2026-12-29", reopened.calendar("2026-12-29"))
        reused = self.collect(Provider())
        self.assertTrue(reused["reused"])
        self.assertEqual(reused["snapshotId"], result["snapshotId"])

    def test_rate_failure_keeps_partial_and_resume_reuses_persisted_pages(self):
        failed = Provider(fail=("SSE", 2))
        partial = self.collect(failed)
        self.assertEqual(partial["status"], "partial")
        self.assertEqual(partial["coverage"], "partial")
        self.assertTrue(partial["snapshotId"])
        resumed_provider = Provider()
        resumed = self.collect(resumed_provider, resume=True)
        self.assertEqual(resumed["status"], "available")
        self.assertEqual(resumed["batchId"], partial["batchId"])
        self.assertEqual(resumed_provider.calls, [("SSE", 2)])
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0], 2)

    def test_stale_or_missing_source_is_not_turned_into_zero(self):
        provider = Provider()
        provider.data["SSE"][0]["f124"] = TIMESTAMP - 86400
        provider.data["SZSE"][0]["f62"] = "-"
        result = self.collect(provider)
        self.assertEqual(result["coverage"], "partial")
        self.assertEqual(result["markets"]["SSE"]["staleOrUnknownDate"], 1)
        snapshot = self.store.db.execute("SELECT payload FROM snapshots WHERE snapshot_id=?", (result["snapshotId"],)).fetchone()
        rows = json.loads(snapshot[0])
        self.assertNotIn("600001", [item["code"] for item in rows])
        self.assertIsNone(next(item["mainNet"] for item in rows if item["code"] == "000001"))

    def test_before_close_and_unverified_calendar_do_not_publish(self):
        with self.assertRaises(ValueError):
            collector.collect(self.store, Provider(), clock=lambda: NOW.replace(hour=14), delay=0)
        provider = Provider()
        provider.calendar = lambda: ["2026-01-01", "2026-01-02"]
        result = self.collect(provider)
        self.assertEqual(result["status"], "failed")
        self.assertFalse(provider.calls)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0], 0)

    def test_holiday_skips_provider_requests_and_saves_calendar(self):
        provider = Provider()
        provider.calendar = lambda: ["2026-12-28", "2026-12-30"]
        result = self.collect(provider)
        self.assertEqual(result["status"], "skipped")
        self.assertFalse(provider.calls)
        self.assertEqual(self.store.calendar("2026-12-29"), ["2026-12-28", "2026-12-30"])

    def test_short_page_is_retained_as_partial_not_complete(self):
        provider = Provider()
        original = provider.page

        def short_page(market, page):
            total, rows = original(market, page)
            return (total, rows[:-1]) if (market, page) == ("SZSE", 1) else (total, rows)

        provider.page = short_page
        result = self.collect(provider)
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["coverage"], "partial")
        self.assertEqual(result["markets"]["SZSE"]["pagesLoaded"], 0)

    def test_failed_refresh_does_not_replace_previous_snapshot(self):
        original = self.collect(Provider())
        failed = self.collect(Provider(fail=("SSE", 1)), refresh=True)
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(self.store.db.execute("SELECT snapshot_id FROM snapshots").fetchone()[0], original["snapshotId"])


if __name__ == "__main__":
    unittest.main()
