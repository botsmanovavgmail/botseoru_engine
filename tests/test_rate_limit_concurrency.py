from __future__ import annotations

import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from common.database import connect, initialize_database
from common.rate_limit import reserve_api_request, restore_api_request_events


class RateLimitConcurrencyTests(unittest.TestCase):
    def test_concurrent_reservations_cannot_exceed_hourly_budget(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "registry.sqlite"
            initialize_database(database)
            barrier = threading.Barrier(2)

            def reserve():
                barrier.wait(timeout=5)
                try:
                    return reserve_api_request(
                        db_path=database,
                        max_requests_per_minute=10,
                        max_requests_per_hour=1,
                        max_requests_per_day=10,
                        min_interval_seconds=0,
                        sleep=lambda _: self.fail("hourly hard limit must not sleep"),
                        clock=lambda: 1_700_000_000.0,
                    )
                except RuntimeError as exc:
                    return str(exc)

            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(lambda _: reserve(), range(2)))

            successes = [value for value in results if isinstance(value, str) and "safety budget reached" not in value]
            failures = [value for value in results if isinstance(value, str) and "safety budget reached" in value]
            self.assertEqual(len(successes), 1, results)
            self.assertEqual(len(failures), 1)
            self.assertIn("safety budget reached", failures[0])
            with connect(database) as db:
                count = db.execute(
                    "SELECT COUNT(*) FROM api_request_log WHERE service='yandex_wordstat'"
                ).fetchone()[0]
            self.assertEqual(count, 1)

    def test_restored_request_events_are_idempotent(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "registry.sqlite"
            events = [{
                "request_id": "restored-1",
                "service": "yandex_wordstat",
                "requested_at": 1_700_000_000.0,
            }]
            self.assertEqual(restore_api_request_events(events, database), 1)
            self.assertEqual(restore_api_request_events(events, database), 0)
            with connect(database) as db:
                row = db.execute(
                    "SELECT service, requested_at FROM api_request_log WHERE request_id=?",
                    ("restored-1",),
                ).fetchone()
            self.assertEqual(row["service"], "yandex_wordstat")
            self.assertEqual(row["requested_at"], 1_700_000_000.0)


if __name__ == "__main__":
    unittest.main()
