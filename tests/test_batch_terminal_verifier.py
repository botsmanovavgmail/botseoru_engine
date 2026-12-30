from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from common.database import connect, initialize_database
from scripts.storage.queue_journal_cursor_store import ensure_cursor_schema
from scripts.storage.queue_journal_schema import build_queue_event
from scripts.storage.task_recovery import task_collection_run_id
from scripts.storage.task_run_catalog import ensure_batch_task_schema
from scripts.storage.batch_terminal_verifier import inspect_batch_terminal_state


class BatchTerminalVerifierTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="batch verifier #? ")
        self.root = Path(self.temp.name)
        self.db_path = self.root / "registry #?.sqlite"
        initialize_database(self.db_path)
        ensure_batch_task_schema(self.db_path)
        ensure_cursor_schema(self.db_path)
        self.batch_id = "BATCH-VERIFY-1"
        self.task_id = "EXP-VERIFY-1"
        self.stream_id = "semantic-expansion-region-225"
        self.created_at = "2026-12-30T10:00:00Z"
        self.outcome_at = "2026-12-30T10:01:00Z"
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-VERIFY','verify','verify',?,?)",
                (self.created_at, self.created_at),
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,"
                "status,priority,created_at,updated_at) "
                "VALUES (?,'KW-VERIFY','225',1,'KW-VERIFY','pending',1,?,?)",
                (self.task_id, self.created_at, self.created_at),
            )
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES (?,'semantic_expansion_batch','running',?,'{}')",
                (self.batch_id, self.created_at),
            )
            db.execute(
                "INSERT INTO semantic_expansion_batch_tasks(batch_run_id,task_id,task_run_id,outcome,recorded_at) "
                "VALUES (?, ?, NULL, 'pending', ?)",
                (self.batch_id, self.task_id, self.created_at),
            )

    def tearDown(self):
        self.temp.cleanup()

    def make_events(self, *, with_outcome=True, with_finalization=False):
        events = []
        created = build_queue_event(
            stream_id=self.stream_id,
            sequence=1,
            event_id=f"batch-created:{self.batch_id}",
            event_type="batch_created",
            recorded_at=self.created_at,
            payload={"batch_run_id": self.batch_id, "task_ids": [self.task_id]},
            precondition={
                "task_status_in": ["pending", "queued", "failed", "collected"],
                "batch_id_absent_or_same_task_set": True,
            },
        )
        events.append(created)
        if not with_outcome:
            return events

        child_id = task_collection_run_id(self.task_id)
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES (?,'wordstat_collection','succeeded',?,'{}')",
                (child_id, self.outcome_at),
            )
            db.execute(
                "UPDATE semantic_expansion_batch_tasks SET task_run_id=?,outcome='collected',recorded_at=? "
                "WHERE batch_run_id=? AND task_id=?",
                (child_id, self.outcome_at, self.batch_id, self.task_id),
            )
        outcome = build_queue_event(
            stream_id=self.stream_id,
            sequence=2,
            event_id="task-outcome:verify-1",
            event_type="task_outcome_recorded",
            recorded_at=self.outcome_at,
            payload={
                "batch_run_id": self.batch_id,
                "task_id": self.task_id,
                "outcome": "collected",
                "task_run_id": child_id,
                "error": None,
                "update_task_status": True,
            },
            precondition={
                "previous_outcome": "pending",
                "previous_recorded_at": self.created_at,
            },
            previous_event_hash=created["event_hash"],
        )
        events.append(outcome)
        if not with_finalization:
            return events

        rows = [{
            "task_id": self.task_id,
            "task_run_id": child_id,
            "outcome": "collected",
            "recorded_at": self.outcome_at,
        }]
        counts = {"collected": 1}
        fingerprint = hashlib.sha256(
            json.dumps(rows, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        payload = {
            "batch_run_id": self.batch_id,
            "counts": counts,
            "status": "succeeded",
            "total": 1,
            "outcome_fingerprint": fingerprint,
        }
        finalized_at = "2026-12-30T10:02:00Z"
        final = build_queue_event(
            stream_id=self.stream_id,
            sequence=3,
            event_id="batch-finalized:verify-1",
            event_type="batch_finalized",
            recorded_at=finalized_at,
            payload=payload,
            precondition={"outcome_fingerprint": fingerprint},
            previous_event_hash=outcome["event_hash"],
        )
        events.append(final)
        summary = "tasks=1; restored=0; collected=1; failed=0; pending=0"
        with connect(self.db_path) as db:
            db.execute(
                "UPDATE pipeline_runs SET status='succeeded',finished_at=?,error_summary=NULL WHERE run_id=?",
                (finalized_at, self.batch_id),
            )
            db.execute(
                "INSERT INTO pipeline_events(run_id,event_type,message,details_json,created_at) "
                "VALUES (?,'semantic_expansion_batch_finished',?,?,?)",
                (
                    self.batch_id,
                    f"Semantic expansion batch succeeded: {summary}",
                    json.dumps(counts, sort_keys=True),
                    finalized_at,
                ),
            )
        return events

    def set_cursor(self, events, sequence=None):
        sequence = len(events) if sequence is None else sequence
        event_hash = events[sequence - 1]["event_hash"] if sequence else "0" * 64
        with connect(self.db_path) as db:
            db.execute(
                "INSERT OR REPLACE INTO semantic_expansion_queue_journal_cursors"
                "(stream_id,sequence,event_hash,updated_at) VALUES (?,?,?,?)",
                (
                    self.stream_id,
                    sequence,
                    event_hash,
                    events[sequence - 1]["recorded_at"] if sequence else self.created_at,
                ),
            )

    def test_running_batch_with_replayed_outcome_is_ready(self):
        events = self.make_events()
        self.set_cursor(events)
        before = self.db_path.read_bytes()
        result = inspect_batch_terminal_state(
            self.db_path, self.batch_id, [self.task_id], events
        )
        after = self.db_path.read_bytes()
        self.assertEqual(result["status"], "not_finalized_ready")
        self.assertEqual(result["counts"], {"collected": 1})
        self.assertEqual(before, after)

    def test_finalized_batch_requires_and_accepts_exact_terminal_state(self):
        events = self.make_events(with_finalization=True)
        self.set_cursor(events)
        result = inspect_batch_terminal_state(
            self.db_path, self.batch_id, [self.task_id], events
        )
        self.assertEqual(result["status"], "already_finalized_verified")
        self.assertEqual(result["finalization_sequence"], 3)

    def test_cursor_behind_finalization_is_blocked(self):
        events = self.make_events(with_finalization=True)
        self.set_cursor(events, sequence=2)
        result = inspect_batch_terminal_state(
            self.db_path, self.batch_id, [self.task_id], events
        )
        self.assertEqual(result["status"], "blocked")
        self.assertEqual(result["reason"], "queue_cursor_lags_finalization")

    def test_missing_successful_child_run_is_blocked(self):
        events = self.make_events()
        child_id = task_collection_run_id(self.task_id)
        with connect(self.db_path) as db:
            db.execute("UPDATE pipeline_runs SET status='failed' WHERE run_id=?", (child_id,))
        self.set_cursor(events)
        result = inspect_batch_terminal_state(
            self.db_path, self.batch_id, [self.task_id], events
        )
        self.assertEqual(result["status"], "blocked")
        self.assertEqual(result["reason"], "successful_child_run_not_verified")

    def test_wrong_outcome_precondition_is_blocked(self):
        events = self.make_events()
        invalid = dict(events[1])
        invalid["precondition"] = {
            "previous_outcome": "failed",
            "previous_recorded_at": self.created_at,
        }
        # Rebuild the event so the test exercises semantic validation, not hash failure.
        events[1] = build_queue_event(
            stream_id=self.stream_id,
            sequence=2,
            event_id=invalid["event_id"],
            event_type=invalid["event_type"],
            recorded_at=invalid["recorded_at"],
            payload=invalid["payload"],
            precondition=invalid["precondition"],
            previous_event_hash=events[0]["event_hash"],
        )
        self.set_cursor(events)
        result = inspect_batch_terminal_state(
            self.db_path, self.batch_id, [self.task_id], events
        )
        self.assertEqual(result["status"], "blocked")
        self.assertEqual(result["reason"], "task_outcome_precondition_mismatch")

    def test_missing_cursor_table_is_blocked_without_schema_repair(self):
        events = self.make_events()
        with connect(self.db_path) as db:
            db.execute("DROP TABLE semantic_expansion_queue_journal_cursors")
        result = inspect_batch_terminal_state(
            self.db_path, self.batch_id, [self.task_id], events
        )
        self.assertEqual(result["status"], "blocked")
        self.assertEqual(result["reason"], "required_schema_missing")

    def test_duplicate_finalization_is_blocked(self):
        events = self.make_events(with_finalization=True)
        prior = events[-1]
        duplicate = build_queue_event(
            stream_id=self.stream_id,
            sequence=4,
            event_id="batch-finalized:verify-duplicate",
            event_type="batch_finalized",
            recorded_at="2026-12-30T10:03:00Z",
            payload=prior["payload"],
            precondition=prior["precondition"],
            previous_event_hash=prior["event_hash"],
        )
        events.append(duplicate)
        self.set_cursor(events)
        result = inspect_batch_terminal_state(
            self.db_path, self.batch_id, [self.task_id], events
        )
        self.assertEqual(result["status"], "blocked")
        self.assertEqual(result["reason"], "duplicate_batch_finalization")

    def test_missing_database_and_missing_schema_fail_closed(self):
        missing = inspect_batch_terminal_state(
            self.root / "absent.sqlite", self.batch_id, [self.task_id], []
        )
        self.assertEqual(missing["reason"], "registry_file_missing")
        empty_path = self.root / "empty.sqlite"
        sqlite3.connect(empty_path).close()
        empty = inspect_batch_terminal_state(
            empty_path, self.batch_id, [self.task_id], []
        )
        self.assertEqual(empty["reason"], "required_schema_missing")


if __name__ == "__main__":
    unittest.main()
