from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from common.database import connect, initialize_database
from common.rate_limit import restore_api_request_events, reserve_api_request


class RateLimitRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / "registry.sqlite"
        initialize_database(self.db)

    def tearDown(self):
        self.temp.cleanup()

    def test_recovered_request_events_restore_exact_rolling_budget_rows(self):
        events = [
            {"request_id": "req-1", "service": "yandex_wordstat", "requested_at": 1700000001.25},
            {"request_id": "req-2", "service": "yandex_wordstat", "requested_at": 1700000002.5},
        ]
        self.assertEqual(restore_api_request_events(events, self.db), 2)
        self.assertEqual(restore_api_request_events(events, self.db), 0)
        with connect(self.db) as db:
            rows = db.execute(
                "SELECT request_id,service,requested_at,outcome FROM api_request_log ORDER BY requested_at"
            ).fetchall()
        self.assertEqual(
            [tuple(row) for row in rows],
            [
                ("req-1", "yandex_wordstat", 1700000001.25, "reserved"),
                ("req-2", "yandex_wordstat", 1700000002.5, "reserved"),
            ],
        )

    def test_conflicting_request_id_fails_closed(self):
        first = {"request_id": "req-1", "service": "yandex_wordstat", "requested_at": 1700000001.0}
        restore_api_request_events([first], self.db)
        conflicting = {**first, "requested_at": 1700000002.0}
        with self.assertRaisesRegex(RuntimeError, "conflicts with local ledger"):
            restore_api_request_events([conflicting], self.db)

    def test_restored_reservations_consume_hourly_budget_before_new_request(self):
        restore_api_request_events([
            {"request_id": "req-recovered", "service": "yandex_wordstat",
             "requested_at": 1_700_000_000.0},
        ], self.db)
        with self.assertRaisesRegex(RuntimeError, "safety budget reached"):
            reserve_api_request(
                db_path=self.db, max_requests_per_minute=10,
                max_requests_per_hour=1, max_requests_per_day=10,
                min_interval_seconds=0,
                sleep=lambda _: self.fail("hard budget must not sleep"),
                clock=lambda: 1_700_000_001.0,
            )
    def test_invalid_non_finite_timestamp_is_rejected(self):
        event = {"request_id": "req-1", "service": "yandex_wordstat", "requested_at": float("inf")}
        with self.assertRaisesRegex(ValueError, "finite"):
            restore_api_request_events([event], self.db)


if __name__ == "__main__":
    unittest.main()
