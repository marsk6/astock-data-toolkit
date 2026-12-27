from __future__ import annotations

import io
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from collect_market_activity import main, status_for
from market_activity.collector import (
    capture,
    collect_concepts,
    collect_pools,
    post_close_date,
)
from market_activity.store import Cache, database_path


class FakeProvider:
    version = "test-provider"

    def __init__(self):
        self.calls = []
        self.pool_frame = pd.DataFrame(
            [{"代码": "000001", "名称": "甲", "成交额": 12.5}]
        )
        self.boards = pd.DataFrame(
            [
                {"板块代码": "BK0001", "板块名称": "概念甲"},
                {"板块代码": "BK0002", "板块名称": "概念乙"},
                {"板块代码": "BK0003", "板块名称": "概念丙"},
            ]
        )
        self.member_exception = None

    def pool(self, dataset, day):
        self.calls.append((dataset, day))
        return self.pool_frame.copy()

    def concept_list(self):
        self.calls.append(("concept_list",))
        return self.boards.copy()

    def concept_members(self, code):
        self.calls.append(("concept_members", code))
        if self.member_exception:
            raise self.member_exception
        return pd.DataFrame([{"代码": "000001", "名称": "甲", "涨跌幅": 0.0}])


class MarketActivityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name)
        self.now = datetime(2026, 12, 25, 17, tzinfo=timezone(timedelta(hours=8)))
        self.clock = lambda: self.now
        self.provider = FakeProvider()

    def test_pools_persist_raw_codes_and_reuse_existing_attempts(self):
        with Cache(self.home) as cache:
            result = collect_pools(
                cache, self.provider, "2026-12-24", delay=0, clock=self.clock
            )
            self.assertEqual(result["status"], "available")
            self.assertFalse(result["source_date_verified"])
            self.assertFalse(result["coverage_verified"])
            for entry in result["pools"].values():
                self.assertEqual(entry["source_date_verified"], 0)
                self.assertEqual(entry["coverage_verified"], 0)
                self.assertFalse(entry["reused"])
            first_calls = list(self.provider.calls)
            repeat = collect_pools(
                cache, self.provider, "2026-12-24", delay=0, clock=self.clock
            )
            self.assertEqual(self.provider.calls, first_calls)
            self.assertTrue(all(item["reused"] for item in repeat["pools"].values()))
        with Cache(self.home, readonly=True) as cache:
            saved = cache.latest("limit_up", "2026-12-24")
            self.assertEqual(
                saved["records"], [{"代码": "000001", "名称": "甲", "成交额": 12.5}]
            )
            self.assertEqual(saved["columns"], ["代码", "名称", "成交额"])

    def test_empty_retry_preserves_earlier_result_and_next_run_retries(self):
        with Cache(self.home) as cache:
            original = collect_pools(
                cache, self.provider, "2026-12-24", delay=0, clock=self.clock
            )
            self.provider.pool_frame = pd.DataFrame()
            failed = collect_pools(
                cache,
                self.provider,
                "2026-12-24",
                refresh=True,
                delay=0,
                clock=self.clock,
            )
            self.assertEqual(failed["status"], "partial")
            self.assertTrue(
                all(item["status"] == "empty" for item in failed["pools"].values())
            )
            latest = cache.latest("limit_up", "2026-12-24", include_records=False)
            retained = cache.latest("limit_up", "2026-12-24", available_only=True)
            self.assertEqual(latest["status"], "empty")
            self.assertEqual(
                retained["capture_id"], original["pools"]["limit_up"]["capture_id"]
            )
            self.assertEqual(retained["records"][0]["代码"], "000001")
            self.provider.pool_frame = pd.DataFrame([{"代码": "000002", "名称": "乙"}])
            recovered = collect_pools(
                cache, self.provider, "2026-12-24", delay=0, clock=self.clock
            )
            self.assertEqual(recovered["status"], "available")
            self.assertFalse(recovered["pools"]["limit_up"]["reused"])
            self.assertEqual(
                cache.latest("limit_up", "2026-12-24")["records"][0]["代码"], "000002"
            )
            self.assertEqual(
                cache.get(retained["capture_id"])["records"][0]["代码"], "000001"
            )

    def test_invalid_codes_and_duplicate_rows_are_retained_but_not_published(self):
        self.provider.pool_frame = pd.DataFrame(
            [{"代码": "1", "名称": "甲"}, {"代码": "1", "名称": "甲"}]
        )
        with Cache(self.home) as cache:
            result = collect_pools(
                cache, self.provider, "2026-12-24", delay=0, clock=self.clock
            )
            self.assertEqual(result["status"], "partial")
            entry = cache.latest("limit_up", "2026-12-24")
            self.assertEqual(entry["status"], "invalid")
            self.assertEqual(len(entry["records"]), 2)
            self.assertIsNone(
                cache.latest("limit_up", "2026-12-24", available_only=True)
            )

    def test_concept_membership_resumes_against_same_list_version(self):
        with Cache(self.home) as cache:
            first = collect_concepts(
                cache, self.provider, max_boards=1, delay=0, clock=self.clock
            )
            self.assertEqual(
                (first["status"], first["available"], first["remaining"]),
                ("partial", 1, 2),
            )
            second = collect_concepts(
                cache, self.provider, max_boards=2, delay=0, clock=self.clock
            )
            self.assertEqual(
                (second["status"], second["available"], second["remaining"]),
                ("available", 3, 0),
            )
            self.assertEqual(first["list"]["capture_id"], second["list"]["capture_id"])
            self.assertEqual(self.provider.calls.count(("concept_list",)), 1)
            self.assertEqual(
                len([x for x in self.provider.calls if x[0] == "concept_members"]), 3
            )
            self.assertFalse(second["source_date_verified"])
            member = cache.latest(
                "concept_members", "2026-12-25", "BK0002", second["list"]["capture_id"]
            )
            self.assertEqual(member["records"][0]["代码"], "000001")
            status = status_for(cache, "2026-12-25")
            self.assertEqual(status["concept_members"]["total"], 3)
            self.assertEqual(
                status["concept_members"]["latest_attempts"]["available"], 3
            )

    def test_rate_limit_stops_without_requesting_remaining_concepts(self):
        class Push2RateLimitError(Exception):
            pass

        self.provider.member_exception = Push2RateLimitError()
        with Cache(self.home) as cache:
            result = collect_concepts(cache, self.provider, delay=0, clock=self.clock)
            self.assertEqual(result["status"], "partial")
            self.assertEqual(result["attempted"], 1)
            self.assertEqual(result["stopped"], "来源限流")
            self.assertEqual(
                len([x for x in self.provider.calls if x[0] == "concept_members"]), 1
            )
            status = status_for(cache, "2026-12-25")
            self.assertEqual(status["concept_members"]["failures"][0]["code"], "BK0001")
            self.assertEqual(
                status["concept_members"]["failures"][0]["error_type"],
                "Push2RateLimitError",
            )

    def test_pool_rate_limit_stops_other_pool_requests(self):
        class Push2RateLimitError(Exception):
            pass

        def limited(dataset, day):
            self.provider.calls.append((dataset, day))
            raise Push2RateLimitError()

        self.provider.pool = limited
        with Cache(self.home) as cache:
            result = collect_pools(
                cache, self.provider, "2026-12-24", delay=0, clock=self.clock
            )
            self.assertEqual(result["status"], "partial")
            self.assertEqual(result["stopped"], "来源限流")
            self.assertEqual(len(self.provider.calls), 1)
            self.assertEqual(len(result["pools"]), 1)

    def test_cross_midnight_concept_response_is_not_a_valid_old_day_snapshot(self):
        moments = iter(
            [
                datetime(2026, 12, 25, 23, 59, 59, tzinfo=self.now.tzinfo),
                datetime(2026, 12, 26, 0, 0, 1, tzinfo=self.now.tzinfo),
            ]
        )
        with Cache(self.home) as cache:
            result = capture(
                cache,
                dataset="concept_list",
                requested_date="2026-12-25",
                endpoint="concepts",
                provider_version="test",
                fetch=self.provider.concept_list,
                clock=lambda: next(moments),
            )
            self.assertEqual(result["status"], "invalid")
            self.assertIn("跨日", result["error_message"])
            self.assertEqual(len(cache.get(result["capture_id"])["records"]), 3)

    def test_corruption_is_reported_instead_of_reusing_or_replacing_data(self):
        with Cache(self.home) as cache:
            result = collect_pools(
                cache, self.provider, "2026-12-24", delay=0, clock=self.clock
            )
            key = result["pools"]["limit_up"]["capture_id"]
            with cache.db:
                cache.db.execute(
                    "UPDATE captures SET records_json='[]' WHERE capture_id=?", (key,)
                )
            calls = list(self.provider.calls)
            with self.assertRaisesRegex(ValueError, "校验失败"):
                collect_pools(
                    cache, self.provider, "2026-12-24", delay=0, clock=self.clock
                )
            self.assertEqual(self.provider.calls, calls)
            with cache.db:
                cache.db.execute(
                    "UPDATE captures SET records_json=NULL WHERE capture_id=?", (key,)
                )
            with self.assertRaisesRegex(ValueError, "校验失败"):
                cache.latest("limit_up", "2026-12-24", available_only=True)

    def test_post_close_boundary_and_readonly_status(self):
        before_close = lambda: self.now.replace(hour=14, minute=59)
        with self.assertRaisesRegex(ValueError, "15:00"):
            post_close_date("2026-12-25", before_close)
        with self.assertRaisesRegex(ValueError, "未来"):
            post_close_date("2026-12-26", self.clock)
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(
                main(["--home", str(self.home), "status", "--date", "2026-12-24"]), 0
            )
        self.assertIn("no_cache", output.getvalue())
        self.assertFalse(database_path(self.home).exists())

    def test_unknown_cache_version_and_nonfinite_delay_are_rejected(self):
        with Cache(self.home) as cache:
            with self.assertRaisesRegex(ValueError, "有限数"):
                collect_pools(
                    cache,
                    self.provider,
                    "2026-12-24",
                    delay=float("nan"),
                    clock=self.clock,
                )
            cache.db.execute("PRAGMA user_version=99")
        with self.assertRaisesRegex(ValueError, "缓存版本"):
            Cache(self.home, readonly=True)


if __name__ == "__main__":
    unittest.main()
