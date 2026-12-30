from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from common.database import connect
from scripts.storage.queue_journal_cursor_store import (
    get_cursor,
    replay_queue_events,
)
from scripts.storage.queue_journal_schema import build_queue_event


class QueueJournalCursorStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / "registry.sqlite"
        with connect(self.db) as db:
            db.execute("CREATE TABLE applied(event_id TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        self.stream = "semantic-expansion-region-225"
        first = build_queue_event(
            stream_id=self.stream, sequence=1, event_id="event-1",
            event_type="task_enqueued", recorded_at="2026-12-20T00:00:00Z",
            payload={"task_id": "EXP-1"}, precondition={"status": "absent"},
        )
        second = build_queue_event(
            stream_id=self.stream, sequence=2, event_id="event-2",
            event_type="task_enqueued", recorded_at="2026-12-20T00:00:01Z",
            payload={"task_id": "EXP-2"}, precondition={"status": "absent"},
            previous_event_hash=first["event_hash"],
        )
        self.events = [first, second]

    def tearDown(self):
        self.temp.cleanup()

    def apply(self, db, event):
        db.execute(
            "INSERT INTO applied(event_id, payload) VALUES (?, ?)",
            (event["event_id"], event["payload"]["task_id"]),
        )

    def test_replay_commits_event_and_cursor_together(self):
        result = replay_queue_events(self.db, self.stream, self.events, self.apply)
        self.assertEqual(result["sequence"], 2)
        self.assertEqual(result["applied_events"], 2)
        self.assertEqual(get_cursor(self.db, self.stream)["event_hash"], self.events[-1]["event_hash"])
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 2)

    def test_replay_is_idempotent_after_cursor_advance(self):
        replay_queue_events(self.db, self.stream, self.events, self.apply)
        result = replay_queue_events(self.db, self.stream, self.events, self.apply)
        self.assertEqual(result["applied_events"], 0)
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 2)

    def test_failed_handler_rolls_back_domain_and_cursor(self):
        def fail(db, event):
            db.execute(
                "INSERT INTO applied(event_id, payload) VALUES (?, ?)",
                (event["event_id"], event["payload"]["task_id"]),
            )
            raise RuntimeError("precondition mismatch")
        with self.assertRaisesRegex(RuntimeError, "precondition mismatch"):
            replay_queue_events(self.db, self.stream, self.events, fail)
        self.assertEqual(get_cursor(self.db, self.stream)["sequence"], 0)
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 0)

    def test_cursor_hash_mismatch_fails_closed_without_mutation(self):
        replay_queue_events(self.db, self.stream, self.events[:1], self.apply)
        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_queue_journal_cursors SET event_hash=? WHERE stream_id=?",
                ("f" * 64, self.stream),
            )
        with self.assertRaisesRegex(RuntimeError, "cursor hash"):
            replay_queue_events(self.db, self.stream, self.events, self.apply)
        cursor = get_cursor(self.db, self.stream)
        self.assertEqual(cursor["sequence"], 1)
        self.assertEqual(cursor["event_hash"], "f" * 64)
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 1)

    def test_cursor_ahead_of_event_stream_fails_closed_without_rollback(self):
        replay_queue_events(self.db, self.stream, self.events, self.apply)
        before = get_cursor(self.db, self.stream)
        with self.assertRaisesRegex(RuntimeError, "ahead"):
            replay_queue_events(self.db, self.stream, self.events[:1], self.apply)
        after = get_cursor(self.db, self.stream)
        self.assertEqual(after["sequence"], before["sequence"])
        self.assertEqual(after["event_hash"], before["event_hash"])
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 2)

    def test_valid_remote_extension_replays_only_unapplied_suffix(self):
        first_result = replay_queue_events(self.db, self.stream, self.events[:1], self.apply)
        self.assertEqual(first_result["applied_events"], 1)
        result = replay_queue_events(self.db, self.stream, self.events, self.apply)
        self.assertEqual(result["sequence"], 2)
        self.assertEqual(result["applied_events"], 1)
        with connect(self.db) as db:
            rows = db.execute(
                "SELECT event_id FROM applied ORDER BY event_id"
            ).fetchall()
            self.assertEqual([row["event_id"] for row in rows], ["event-1", "event-2"])


    def test_retry_after_transient_handler_failure_applies_events_once(self):
        calls = []

        def fail_once(db, event):
            calls.append(event["event_id"])
            if event["sequence"] == 1:
                db.execute(
                    "INSERT INTO applied(event_id, payload) VALUES (?, ?)",
                    (event["event_id"], event["payload"]["task_id"]),
                )
                raise RuntimeError("temporary local write failure")
            self.apply(db, event)

        with self.assertRaisesRegex(RuntimeError, "temporary local write failure"):
            replay_queue_events(self.db, self.stream, self.events, fail_once)
        self.assertEqual(get_cursor(self.db, self.stream)["sequence"], 0)
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 0)

        result = replay_queue_events(self.db, self.stream, self.events, self.apply)
        self.assertEqual(result["sequence"], 2)
        self.assertEqual(result["applied_events"], 2)
        with connect(self.db) as db:
            rows = db.execute(
                "SELECT event_id FROM applied ORDER BY event_id"
            ).fetchall()
            self.assertEqual([row["event_id"] for row in rows], ["event-1", "event-2"])


    def test_transaction_guard_runs_under_write_reservation_and_sees_full_stream(self):
        seen = []

        def guard(db, events, event):
            self.assertTrue(db.in_transaction)
            self.assertEqual(len(events), 2)
            self.assertIn(event["event_id"], {"event-1", "event-2"})
            contender = sqlite3.connect(self.db, timeout=0.01)
            try:
                with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                    contender.execute("BEGIN IMMEDIATE")
            finally:
                contender.close()
            seen.append(event["event_id"])

        replay_queue_events(
            self.db, self.stream, self.events, self.apply,
            transaction_guard=guard,
        )
        self.assertEqual(seen, ["event-1", "event-2"])

    def test_transaction_guard_failure_rolls_back_domain_and_cursor(self):
        def reject(db, events, event):
            self.assertTrue(db.in_transaction)
            raise RuntimeError("lineage mismatch")

        with self.assertRaisesRegex(RuntimeError, "lineage mismatch"):
            replay_queue_events(
                self.db, self.stream, self.events, self.apply,
                transaction_guard=reject,
            )
        self.assertEqual(get_cursor(self.db, self.stream)["sequence"], 0)
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
