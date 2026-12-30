from __future__ import annotations

import importlib.util
import sqlite3
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

from common.database import connect, initialize_database


class FakeResponse:
    status_code = 200

    def raise_for_status(self):
        return None

    def json(self):
        return {"results": []}


class FakeSession:
    events = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def post(self, *args, **kwargs):
        self.events.append("http")
        return FakeResponse()


class WordstatCollectorRequestGuardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.db = self.root / "registry.sqlite"
        initialize_database(self.db)
        self.events = []
        FakeSession.events = self.events
        fake_requests = types.SimpleNamespace(
            Session=FakeSession,
            RequestException=type("RequestException", (Exception,), {}),
        )
        source = Path(__file__).resolve().parents[1] / "scripts" / "collectors" / "wordstat_collector.py"
        spec = importlib.util.spec_from_file_location("wordstat_collector_request_guard_test", source)
        self.module = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, {"requests": fake_requests}):
            spec.loader.exec_module(self.module)

    def tearDown(self):
        self.temp.cleanup()

    def reserve(self, **kwargs):
        self.events.append("reserve")
        with connect(kwargs["db_path"]) as db:
            db.execute(
                "INSERT INTO api_request_log(request_id,service,requested_at) VALUES (?,?,?)",
                ("request-1", "yandex_wordstat", 1700000000.5),
            )
        return "request-1"

    def finish(self, request_id, outcome, http_status=None, error_summary=None, db_path=None):
        self.events.append(("finish", outcome))

    def configure(self):
        self.module.get_yandex_credentials = lambda: ("api-key", "folder-id")
        self.module.reserve_api_request = self.reserve
        self.module.finish_api_request = self.finish

    def test_intent_and_request_ledger_are_persisted_before_http(self):
        self.configure()
        output = self.root / "result.csv"
        rows = self.module.collect(
            ["metal desk"], "225", 100, output, self.db,
            before_request=lambda: self.events.append("intent"),
            on_request_reserved=lambda request_id, requested_at: self.events.append(
                ("ledger", request_id, requested_at)
            ),
        )
        self.assertEqual(rows, 0)
        self.assertEqual(
            self.events,
            [
                "reserve",
                "intent",
                ("ledger", "request-1", 1700000000.5),
                "http",
                ("finish", "succeeded"),
            ],
        )
        self.assertTrue(output.is_file())
        self.assertEqual(len(output.read_text(encoding="utf-8-sig").splitlines()), 1)

    def test_intent_marker_failure_prevents_http_and_finishes_reservation(self):
        self.configure()
        def fail_intent():
            self.events.append("intent")
            raise RuntimeError("release unavailable")
        with self.assertRaisesRegex(RuntimeError, "release unavailable"):
            self.module.collect(
                ["metal desk"], "225", 100, self.root / "result.csv", self.db,
                before_request=fail_intent,
                on_request_reserved=lambda request_id, requested_at: self.events.append("ledger"),
            )
        self.assertNotIn("http", self.events)
        self.assertEqual(self.events[-1], ("finish", "failed"))

    def test_request_event_failure_prevents_http(self):
        self.configure()
        def fail_ledger(request_id, requested_at):
            self.events.append("ledger")
            raise RuntimeError("request event release unavailable")
        with self.assertRaisesRegex(RuntimeError, "request event release unavailable"):
            self.module.collect(
                ["metal desk"], "225", 100, self.root / "result.csv", self.db,
                before_request=lambda: self.events.append("intent"),
                on_request_reserved=fail_ledger,
            )
        self.assertNotIn("http", self.events)
        self.assertEqual(self.events[-1], ("finish", "failed"))


if __name__ == "__main__":
    unittest.main()
