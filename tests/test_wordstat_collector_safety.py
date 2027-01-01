from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import requests

from common.database import connect, initialize_database

from scripts.collectors import wordstat_collector


class _TimeoutSession:
    def __init__(self):
        self.post_calls = 0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def post(self, *args, **kwargs):
        self.post_calls += 1
        raise requests.Timeout("response timed out")


class WordstatCollectorSafetyTests(unittest.TestCase):
    def test_ambiguous_timeout_is_not_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "result.csv"
            database = Path(directory) / "registry.sqlite"
            initialize_database(database)
            session = _TimeoutSession()
            reserved = []
            markers = []

            def reserve(**kwargs):
                reserved.append(kwargs)
                with connect(kwargs["db_path"]) as db:
                    db.execute(
                        "INSERT INTO api_request_log(request_id,service,requested_at) VALUES (?,?,?)",
                        ("request-1", kwargs.get("service", "yandex_wordstat"), 1700000000.0),
                    )
                return "request-1"

            with (
                patch.object(wordstat_collector, "get_yandex_credentials", return_value=("key", "folder")),
                patch.object(wordstat_collector, "reserve_api_request", side_effect=reserve),
                patch.object(wordstat_collector, "finish_api_request") as finish,
                patch.object(wordstat_collector.requests, "Session", return_value=session),
            ):
                with self.assertRaisesRegex(RuntimeError, "automatic retry is disabled"):
                    wordstat_collector.collect(
                        ["metal desk"],
                        "225",
                        100,
                        output,
                        database,
                        before_request=lambda: markers.append("intent"),
                        on_request_reserved=lambda request_id, requested_at: markers.append("ledger"),
                    )

            self.assertEqual(session.post_calls, 1)
            self.assertEqual(len(reserved), 1)
            self.assertEqual(markers, ["intent", "ledger"])
            finish.assert_called_once()
            self.assertEqual(finish.call_args.args[:3], ("request-1", "failed", None))

    def test_collection_without_durable_callbacks_is_rejected_before_reservation(self):
        with tempfile.TemporaryDirectory() as directory:
            with (
                patch.object(wordstat_collector, "get_yandex_credentials") as credentials,
                patch.object(wordstat_collector, "reserve_api_request") as reserve,
            ):
                with self.assertRaisesRegex(RuntimeError, "both durable before_request"):
                    wordstat_collector.collect(
                        ["metal desk"], "225", 100,
                        Path(directory) / "result.csv",
                        Path(directory) / "registry.sqlite",
                    )
            credentials.assert_not_called()
            reserve.assert_not_called()


if __name__ == "__main__":
    unittest.main()
