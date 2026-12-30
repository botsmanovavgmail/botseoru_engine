from __future__ import annotations

import tempfile
import unittest
from unittest.mock import patch

from tests.queue_journal_test_utils import LocalQueueJournal
from pathlib import Path

from common.database import connect, initialize_database
from scripts.storage.task_recovery import task_collection_run_id
from scripts.storage.task_run_catalog import (
    batch_task_rows, create_batch_run, finalize_batch_run, record_batch_task_success,
    link_task_run, update_batch_task_outcome, reconcile_pending_batch_links,
    _apply_batch_finalized_event, _apply_queue_event,
)
from scripts.storage.queue_journal_schema import build_queue_event
from scripts.storage.queue_journal_cursor_store import replay_queue_events, ensure_cursor_schema


class TaskRunCatalogTests(unittest.TestCase):
    def setUp(self):
        self.queue_journal = LocalQueueJournal()
        self.queue_journal_patch = patch(
            "scripts.storage.queue_journal_service.append_and_replay_queue_event",
            side_effect=self.queue_journal.append,
        )
        self.queue_journal_patch.start()
        self.queue_read_catalog_patch = patch(
            "scripts.storage.task_run_catalog._read_queue_events",
            side_effect=lambda repo, stream_id: self.queue_journal.events.get(stream_id, []),
        )
        self.queue_read_catalog_patch.start()
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / "registry.sqlite"
        initialize_database(self.db)
        with connect(self.db) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('SOURCE','wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')"
            )
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW','query','query','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,"
                "status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW','225',1,'KW','pending',1,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                """INSERT INTO observation_partitions(
                       partition_id,run_id,file_name,schema_version,row_count,sha256,storage_locator,verified_at
                   ) VALUES ('PART-SOURCE','SOURCE','source.sqlite',1,1,?, 'test://source','2026-01-01T00:00:00Z')""",
                ("0" * 64,),
            )
            db.execute(
                "INSERT INTO observation_index(observation_id,keyword_id,region_id,run_id,partition_id) "
                "VALUES ('OBS-EXP-1','KW','225','SOURCE','PART-SOURCE')"
            )
            db.execute(
                """INSERT INTO keyword_observations(
                       observation_id,keyword_id,run_id,base_phrase,region_id,impressions,collected_at
                   ) VALUES ('OBS-EXP-1','KW','SOURCE','query','225',10,'2026-01-01T00:00:00Z')"""
            )
            db.execute(
                """INSERT INTO semantic_expansion_lineage(
                       task_id,parent_keyword_id,source_observation_id,root_keyword_id,
                       depth,source_run_id,created_at
                   ) VALUES ('EXP-1','KW','OBS-EXP-1','KW',1,'SOURCE','2026-01-01T00:00:00Z')"""
            )
        stream_id = "semantic-expansion-region-225"
        enqueue = build_queue_event(
            stream_id=stream_id, sequence=1, event_id="enqueue:EXP-1",
            event_type="tasks_enqueued", recorded_at="2026-01-01T00:00:00Z",
            payload={"region_id": "225", "tasks": [{
                "task_id": "EXP-1", "keyword_id": "KW",
                "lineage": [{
                    "parent_keyword_id": "KW", "source_observation_id": "OBS-EXP-1",
                    "root_keyword_id": "KW", "depth": 1, "source_run_id": "SOURCE",
                    "created_at": "2026-01-01T00:00:00Z",
                }],
            }]},
            precondition={"status": "absent"},
        )
        self.queue_journal.events[stream_id] = [enqueue]
        ensure_cursor_schema(self.db)
        with connect(self.db) as db:
            db.execute(
                """INSERT INTO semantic_expansion_queue_journal_cursors(
                       stream_id,sequence,event_hash,updated_at
                   ) VALUES (?,?,?,?)""",
                (stream_id, 1, enqueue["event_hash"], enqueue["recorded_at"]),
            )

    def tearDown(self):
        self.queue_read_catalog_patch.stop()
        self.queue_journal_patch.stop()
        self.temp.cleanup()

    def create_child_run(self):
        child = task_collection_run_id("EXP-1")
        with connect(self.db) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES (?,'wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')",
                (child,),
            )
        return child

    def test_batch_and_task_runs_link_and_retry_idempotently(self):
        create_batch_run(self.db, "BATCH-1", ["EXP-1"])
        pending = batch_task_rows(self.db, "BATCH-1")
        self.assertEqual(pending[0]["outcome"], "pending")
        self.assertIsNone(pending[0]["task_run_id"])
        child = self.create_child_run()
        self.assertEqual(link_task_run(self.db, "BATCH-1", "EXP-1", "collected"), child)
        self.assertEqual(link_task_run(self.db, "BATCH-1", "EXP-1", "restored"), child)
        rows = batch_task_rows(self.db, "BATCH-1")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["task_run_id"], child)
        self.assertEqual(rows[0]["outcome"], "restored")
        self.assertEqual(rows[0]["task_run_status"], "succeeded")
        summary = finalize_batch_run(self.db, "BATCH-1")
        self.assertEqual(summary["status"], "succeeded")
        self.assertEqual(summary["counts"], {"restored": 1})
        finalize_batch_run(self.db, "BATCH-1")
        with connect(self.db) as db:
            events = db.execute(
                "SELECT COUNT(*) FROM pipeline_events "
                "WHERE run_id='BATCH-1' AND event_type='semantic_expansion_batch_finished'"
            ).fetchone()[0]
        self.assertEqual(events, 1)


    def test_task_success_transition_rechecks_lineage_under_write_lock(self):
        create_batch_run(self.db, "BATCH-LINEAGE-BLOCK", ["EXP-1"])
        child = self.create_child_run()
        with connect(self.db) as db:
            db.execute("DELETE FROM semantic_expansion_lineage WHERE task_id='EXP-1'")
        stream_id = "semantic-expansion-region-225"
        before_events = len(self.queue_journal.events[stream_id])
        with connect(self.db) as db:
            before_cursor = db.execute(
                "SELECT sequence FROM semantic_expansion_queue_journal_cursors WHERE stream_id=?",
                (stream_id,),
            ).fetchone()["sequence"]
        with self.assertRaisesRegex(RuntimeError, "differs from durable enqueue journal"):
            record_batch_task_success(self.db, "BATCH-LINEAGE-BLOCK", "EXP-1", "collected")
        self.assertEqual(len(self.queue_journal.events[stream_id]), before_events + 1)
        with connect(self.db) as db:
            cursor = db.execute(
                "SELECT sequence FROM semantic_expansion_queue_journal_cursors WHERE stream_id=?",
                (stream_id,),
            ).fetchone()["sequence"]
        self.assertEqual(cursor, before_cursor)
        row = batch_task_rows(self.db, "BATCH-LINEAGE-BLOCK")[0]
        self.assertEqual(row["outcome"], "pending")
        self.assertIsNone(row["task_run_id"])
        self.assertIsNotNone(child)

    def test_batch_success_finalization_rechecks_lineage(self):
        create_batch_run(self.db, "BATCH-LINEAGE-FINAL", ["EXP-1"])
        self.create_child_run()
        record_batch_task_success(self.db, "BATCH-LINEAGE-FINAL", "EXP-1", "collected")
        with connect(self.db) as db:
            db.execute("DELETE FROM semantic_expansion_lineage WHERE task_id='EXP-1'")
        stream_id = "semantic-expansion-region-225"
        before_events = len(self.queue_journal.events[stream_id])
        with connect(self.db) as db:
            before_cursor = db.execute(
                "SELECT sequence FROM semantic_expansion_queue_journal_cursors WHERE stream_id=?",
                (stream_id,),
            ).fetchone()["sequence"]
        with self.assertRaisesRegex(RuntimeError, "differs from durable enqueue journal"):
            finalize_batch_run(self.db, "BATCH-LINEAGE-FINAL")
        self.assertEqual(len(self.queue_journal.events[stream_id]), before_events + 1)
        with connect(self.db) as db:
            cursor = db.execute(
                "SELECT sequence FROM semantic_expansion_queue_journal_cursors WHERE stream_id=?",
                (stream_id,),
            ).fetchone()["sequence"]
            status = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-LINEAGE-FINAL'"
            ).fetchone()["status"]
        self.assertEqual(status, "running")
        self.assertEqual(cursor, before_cursor)

    def test_finalize_rejects_second_call_without_extending_journal(self):
        create_batch_run(self.db, "BATCH-FINALIZE-ONCE", ["EXP-1"])
        finalize_batch_run(self.db, "BATCH-FINALIZE-ONCE")
        stream_id = "semantic-expansion-region-225"
        before = len(self.queue_journal.events[stream_id])
        with self.assertRaisesRegex(ValueError, "without verified terminal journal state"):
            finalize_batch_run(self.db, "BATCH-FINALIZE-ONCE")
        self.assertEqual(len(self.queue_journal.events[stream_id]), before)

    def test_finalization_event_replay_rejects_terminal_parent_and_bad_precondition(self):
        create_batch_run(self.db, "BATCH-SEALED-GUARD", ["EXP-1"])
        finalize_batch_run(self.db, "BATCH-SEALED-GUARD")
        stream_id = "semantic-expansion-region-225"
        event = self.queue_journal.events[stream_id][-1]

        with connect(self.db) as db:
            db.execute(
                "UPDATE pipeline_runs SET status='failed' WHERE run_id='BATCH-SEALED-GUARD'"
            )
            with self.assertRaisesRegex(ValueError, "already finalized"):
                _apply_batch_finalized_event(db, event)
            self.assertEqual(
                db.execute(
                    "SELECT status FROM pipeline_runs WHERE run_id='BATCH-SEALED-GUARD'"
                ).fetchone()["status"],
                "failed",
            )

        invalid = dict(event)
        invalid["precondition"] = {"outcome_fingerprint": "0" * 64}
        with connect(self.db) as db:
            with self.assertRaisesRegex(ValueError, "precondition mismatch"):
                _apply_batch_finalized_event(db, invalid)

    def test_finalize_event_published_before_crash_replays_on_retry(self):
        create_batch_run(self.db, "BATCH-FINALIZE-RECOVER", ["EXP-1"])
        stream_id = "semantic-expansion-region-225"
        attempts = {"count": 0}

        def publish_then_crash_or_replay(**kwargs):
            attempts["count"] += 1
            stream = self.queue_journal.events.setdefault(kwargs["stream_id"], [])
            if attempts["count"] == 1:
                event = build_queue_event(
                    stream_id=kwargs["stream_id"],
                    sequence=len(stream) + 1,
                    event_id=kwargs["event_id"],
                    event_type=kwargs["event_type"],
                    recorded_at="2026-01-03T00:00:00Z",
                    payload=kwargs["payload"],
                    precondition=kwargs["precondition"],
                    previous_event_hash=stream[-1]["event_hash"] if stream else "0" * 64,
                )
                stream.append(event)
                raise RuntimeError("simulated crash after finalization publication")
            return replay_queue_events(
                self.db, kwargs["stream_id"], stream, _apply_queue_event
            )

        with patch(
            "scripts.storage.queue_journal_service.append_and_replay_queue_event",
            side_effect=publish_then_crash_or_replay,
        ):
            with self.assertRaisesRegex(RuntimeError, "after finalization publication"):
                finalize_batch_run(self.db, "BATCH-FINALIZE-RECOVER")
            with connect(self.db) as db:
                parent = db.execute(
                    "SELECT status FROM pipeline_runs WHERE run_id='BATCH-FINALIZE-RECOVER'"
                ).fetchone()
                cursor = db.execute(
                    "SELECT sequence FROM semantic_expansion_queue_journal_cursors WHERE stream_id=?",
                    (stream_id,),
                ).fetchone()
            self.assertEqual(parent["status"], "running")
            # The finalization event is durable remotely but has not been applied locally.
            self.assertEqual(cursor["sequence"], 2)
            self.assertEqual(len(self.queue_journal.events[stream_id]), 3)

            summary = finalize_batch_run(self.db, "BATCH-FINALIZE-RECOVER")

        self.assertEqual(summary["status"], "partial")
        with connect(self.db) as db:
            parent = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-FINALIZE-RECOVER'"
            ).fetchone()
            cursor = db.execute(
                "SELECT sequence FROM semantic_expansion_queue_journal_cursors WHERE stream_id=?",
                (stream_id,),
            ).fetchone()
            finished = db.execute(
                "SELECT COUNT(*) FROM pipeline_events WHERE run_id='BATCH-FINALIZE-RECOVER' "
                "AND event_type='semantic_expansion_batch_finished'"
            ).fetchone()[0]
        self.assertEqual(parent["status"], "partial")
        # Retry replays the already-published finalization event exactly once.
        self.assertEqual(cursor["sequence"], 3)
        self.assertEqual(finished, 1)

    def test_finalized_batch_rejects_late_task_transitions_and_reuse(self):
        create_batch_run(self.db, "BATCH-SEALED", ["EXP-1"])
        child = self.create_child_run()
        link_task_run(self.db, "BATCH-SEALED", "EXP-1", "collected")
        finalize_batch_run(self.db, "BATCH-SEALED")
        stream_id = "semantic-expansion-region-225"
        event_count = len(self.queue_journal.events[stream_id])

        with self.assertRaisesRegex(ValueError, "after batch finalization"):
            update_batch_task_outcome(self.db, "BATCH-SEALED", "EXP-1", "pending")
        with self.assertRaisesRegex(ValueError, "finalized batch"):
            create_batch_run(self.db, "BATCH-SEALED", ["EXP-1"])

        self.assertEqual(len(self.queue_journal.events[stream_id]), event_count)
        row = batch_task_rows(self.db, "BATCH-SEALED")[0]
        self.assertEqual(row["outcome"], "collected")
        self.assertEqual(row["task_run_id"], child)
        with connect(self.db) as db:
            parent = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-SEALED'"
            ).fetchone()
        self.assertEqual(parent["status"], "succeeded")


    def test_failed_task_is_preserved_without_child_run(self):
        create_batch_run(self.db, "BATCH-1", ["EXP-1"])
        self.assertIsNone(
            update_batch_task_outcome(self.db, "BATCH-1", "EXP-1", "failed")
        )
        rows = batch_task_rows(self.db, "BATCH-1")
        self.assertEqual(rows[0]["outcome"], "failed")
        self.assertIsNone(rows[0]["task_run_id"])
        self.assertIsNone(rows[0]["task_run_status"])
        summary = finalize_batch_run(self.db, "BATCH-1")
        self.assertEqual(summary["status"], "failed")
        self.assertEqual(summary["counts"], {"failed": 1})

    def test_pending_batch_finalizes_as_partial(self):
        create_batch_run(self.db, "BATCH-1", ["EXP-1"])
        summary = finalize_batch_run(self.db, "BATCH-1")
        self.assertEqual(summary["status"], "partial")
        self.assertEqual(summary["counts"], {"pending": 1})

    def test_running_batch_claim_blocks_a_second_recovery_batch(self):
        create_batch_run(self.db, "BATCH-1", ["EXP-1"])
        with self.assertRaisesRegex(ValueError, "already claimed by running batch BATCH-1"):
            create_batch_run(self.db, "BATCH-2", ["EXP-1"])

    def test_cannot_link_before_child_import_or_unknown_batch(self):
        create_batch_run(self.db, "BATCH-1", ["EXP-1"])
        with self.assertRaisesRegex(ValueError, "must be imported"):
            link_task_run(self.db, "BATCH-1", "EXP-1", "collected")
        with self.assertRaisesRegex(ValueError, "does not exist"):
            link_task_run(self.db, "MISSING", "EXP-1", "collected")

    def test_batch_requires_known_unique_tasks(self):
        with self.assertRaisesRegex(ValueError, "unique"):
            create_batch_run(self.db, "BATCH-DUP", ["EXP-1", "EXP-1"])
        with self.assertRaisesRegex(ValueError, "unknown"):
            create_batch_run(self.db, "BATCH-MISSING", ["EXP-404"])
        with connect(self.db) as db:
            self.assertIsNone(
                db.execute(
                    "SELECT 1 FROM pipeline_runs WHERE run_id='BATCH-MISSING'"
                ).fetchone()
            )


    def test_batch_id_cannot_be_reused_with_a_different_task_set(self):
        create_batch_run(self.db, "BATCH-1", ["EXP-1"])
        with connect(self.db) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-2','query-2','query-2','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,"
                "status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-2','KW-2','225',1,'KW-2','pending',1,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
        with self.assertRaisesRegex(ValueError, "different task set"):
            create_batch_run(self.db, "BATCH-1", ["EXP-1", "EXP-2"])


    def test_pending_link_is_reconciled_after_child_import(self):
        create_batch_run(self.db, "BATCH-INTERRUPTED", ["EXP-1"])
        child = self.create_child_run()
        repaired = reconcile_pending_batch_links(self.db, "BATCH-INTERRUPTED")
        self.assertEqual(repaired, [{
            "batch_run_id": "BATCH-INTERRUPTED",
            "task_id": "EXP-1",
            "task_run_id": child,
            "outcome": "restored",
        }])
        row = batch_task_rows(self.db, "BATCH-INTERRUPTED")[0]
        self.assertEqual(row["task_run_id"], child)
        self.assertEqual(row["outcome"], "restored")
        with connect(self.db) as db:
            parent_status = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-INTERRUPTED'"
            ).fetchone()["status"]
            status = db.execute(
                "SELECT status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()["status"]
        self.assertEqual(status, "collected")
        self.assertEqual(parent_status, "succeeded")
        self.assertEqual(reconcile_pending_batch_links(self.db), [])


    def test_reconciliation_ignores_missing_and_non_succeeded_child_runs(self):
        cases = [
            ("MISSING", None, None),
            ("RUNNING", "wordstat_collection", "running"),
            ("FAILED", "wordstat_collection", "failed"),
            ("WRONG-STAGE", "semantic_expansion_batch", "succeeded"),
        ]
        for index, (batch_id, stage, status) in enumerate(cases):
            task_id = "EXP-1" if index == 0 else f"EXP-CASE-{index}"
            if index:
                keyword_id = f"KW-CASE-{index}"
                with connect(self.db) as db:
                    db.execute(
                        "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                        "VALUES (?,?,?,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                        (keyword_id, keyword_id, keyword_id),
                    )
                    db.execute(
                        "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,"
                        "status,priority,source_collection_run_id,created_at,updated_at) "
                        "VALUES (?,?, '225',1,?,'pending',1,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                        (task_id, keyword_id, keyword_id),
                    )
            create_batch_run(self.db, batch_id, [task_id])
            if stage is not None:
                child_id = task_collection_run_id(task_id)
                # The deterministic child ID is unique across batches, so only
                # insert it once and update it for each non-success scenario.
                with connect(self.db) as db:
                    existing = db.execute(
                        "SELECT 1 FROM pipeline_runs WHERE run_id=?", (child_id,)
                    ).fetchone()
                    if existing:
                        db.execute(
                            "UPDATE pipeline_runs SET stage=?, status=? WHERE run_id=?",
                            (stage, status, child_id),
                        )
                    else:
                        db.execute(
                            "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                            "VALUES (?,?,?,?, '{}')",
                            (child_id, stage, status, "2026-01-01T00:00:00Z"),
                        )
            self.assertEqual(reconcile_pending_batch_links(self.db, batch_id), [])
            row = batch_task_rows(self.db, batch_id)[0]
            self.assertEqual(row["outcome"], "pending")
            self.assertIsNone(row["task_run_id"])

    def test_reconciliation_keeps_parent_partial_when_other_task_is_pending(self):
        with connect(self.db) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-2','query-2','query-2','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,"
                "status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-2','KW-2','225',1,'KW-2','pending',1,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
        create_batch_run(self.db, "BATCH-MIXED", ["EXP-1", "EXP-2"])
        child = self.create_child_run()
        repaired = reconcile_pending_batch_links(self.db, "BATCH-MIXED")
        self.assertEqual(len(repaired), 1)
        self.assertEqual(repaired[0]["task_run_id"], child)
        rows = {row["task_id"]: row for row in batch_task_rows(self.db, "BATCH-MIXED")}
        self.assertEqual(rows["EXP-1"]["outcome"], "restored")
        self.assertEqual(rows["EXP-2"]["outcome"], "pending")
        with connect(self.db) as db:
            parent_status = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-MIXED'"
            ).fetchone()["status"]
        self.assertEqual(parent_status, "partial")


    def test_reconciliation_repairs_running_batch_after_task_was_marked_collected(self):
        create_batch_run(self.db, "BATCH-COLLECTED", ["EXP-1"])
        child = self.create_child_run()
        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='collected' WHERE task_id='EXP-1'"
            )
        repaired = reconcile_pending_batch_links(self.db, "BATCH-COLLECTED")
        self.assertEqual(repaired, [{
            "batch_run_id": "BATCH-COLLECTED",
            "task_id": "EXP-1",
            "task_run_id": child,
            "outcome": "restored",
        }])
        self.assertEqual(batch_task_rows(self.db, "BATCH-COLLECTED")[0]["outcome"], "restored")
        with connect(self.db) as db:
            parent = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-COLLECTED'"
            ).fetchone()
        self.assertEqual(parent["status"], "succeeded")

    def test_reconciliation_finalizes_batch_after_success_event_was_replayed(self):
        create_batch_run(self.db, "BATCH-REPLAYED-SUCCESS", ["EXP-1"])
        child = self.create_child_run()
        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_batch_tasks "
                "SET task_run_id=?, outcome='collected', recorded_at='2026-01-02T00:00:00Z' "
                "WHERE batch_run_id='BATCH-REPLAYED-SUCCESS' AND task_id='EXP-1'",
                (child,),
            )
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='collected' WHERE task_id='EXP-1'"
            )
        # Models queue-event replay succeeding before the previous worker died,
        # with parent finalization still not reached.
        with connect(self.db) as db:
            db.execute(
                "UPDATE pipeline_runs SET status='running', finished_at=NULL "
                "WHERE run_id='BATCH-REPLAYED-SUCCESS'"
            )

        self.assertEqual(reconcile_pending_batch_links(self.db), [])
        with connect(self.db) as db:
            parent = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-REPLAYED-SUCCESS'"
            ).fetchone()
            finished = db.execute(
                "SELECT COUNT(*) FROM pipeline_events WHERE run_id='BATCH-REPLAYED-SUCCESS' "
                "AND event_type='semantic_expansion_batch_finished'"
            ).fetchone()[0]
        self.assertEqual(parent["status"], "succeeded")
        self.assertEqual(finished, 1)

    def test_reconciliation_skips_already_finalized_partial_batch(self):
        create_batch_run(self.db, "BATCH-FINALIZED-PARTIAL", ["EXP-1"])
        summary = finalize_batch_run(self.db, "BATCH-FINALIZED-PARTIAL")
        self.assertEqual(summary["status"], "partial")
        child = self.create_child_run()
        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='collected' WHERE task_id='EXP-1'"
            )
        self.assertEqual(reconcile_pending_batch_links(self.db), [])
        row = batch_task_rows(self.db, "BATCH-FINALIZED-PARTIAL")[0]
        self.assertEqual(row["outcome"], "pending")
        self.assertIsNone(row["task_run_id"])
        with connect(self.db) as db:
            parent = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-FINALIZED-PARTIAL'"
            ).fetchone()
        self.assertEqual(parent["status"], "partial")
        self.assertIsNotNone(child)

    def test_reconciliation_does_not_reopen_filtered_or_cancelled_tasks(self):
        with connect(self.db) as db:
            db.executemany(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES (?,?,?,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                [("KW2", "query two", "query two"), ("KW-FILTERED", "filtered", "filtered")],
            )
            for task_id, keyword_id, status in (
                ("EXP-FILTERED", "KW-FILTERED", "filtered"),
                ("EXP-CANCELLED", "KW2", "cancelled"),
            ):
                db.execute(
                    "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,"
                    "status,priority,source_collection_run_id,created_at,updated_at) "
                    "VALUES (?,?, '225',1,'KW',?,1,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                    (task_id, keyword_id, status),
                )
        for task_id, batch_id, expected_status in (
            ("EXP-FILTERED", "BATCH-FILTERED", "filtered"),
            ("EXP-CANCELLED", "BATCH-CANCELLED", "cancelled"),
        ):
            with self.assertRaisesRegex(ValueError, "terminal"):
                create_batch_run(self.db, batch_id, [task_id])
            self.assertEqual(reconcile_pending_batch_links(self.db, batch_id), [])
            with connect(self.db) as db:
                status = db.execute(
                    "SELECT status FROM semantic_expansion_tasks WHERE task_id=?", (task_id,)
                ).fetchone()["status"]
            self.assertEqual(status, expected_status)

    def test_batch_created_event_rejects_foreign_region_and_bad_precondition(self):
        with connect(self.db) as db:
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,"
                "status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-2','KW','999',1,'KW','pending',1,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
        event = {
            "event_type": "batch_created",
            "stream_id": "semantic-expansion-region-225",
            "recorded_at": "2026-01-02T00:00:00Z",
            "payload": {"batch_run_id": "BATCH-CROSS-REGION", "task_ids": ["EXP-2"]},
            "precondition": {
                "task_status_in": ["pending", "queued", "failed", "collected"],
                "batch_id_absent_or_same_task_set": True,
            },
        }
        with connect(self.db) as db:
            with self.assertRaisesRegex(ValueError, "stream does not match"):
                _apply_queue_event(db, event)
            bad = dict(event)
            bad["precondition"] = {"task_status_in": ["pending"]}
            with self.assertRaisesRegex(ValueError, "precondition mismatch"):
                _apply_queue_event(db, bad)

    def test_task_outcome_event_rejects_invalid_contract_and_wrong_region(self):
        create_batch_run(self.db, "BATCH-CONTRACT", ["EXP-1"])
        child = self.create_child_run()
        base = {
            "event_type": "task_outcome_recorded",
            "stream_id": "semantic-expansion-region-225",
            "recorded_at": "2026-01-02T00:00:00Z",
            "precondition": {
                "previous_outcome": "pending",
                "previous_recorded_at": batch_task_rows(self.db, "BATCH-CONTRACT")[0]["recorded_at"],
            },
            "payload": {
                "batch_run_id": "BATCH-CONTRACT",
                "task_id": "EXP-1",
                "outcome": "collected",
                "task_run_id": child,
                "error": None,
                "update_task_status": True,
            },
        }
        invalid = dict(base)
        invalid["payload"] = {**base["payload"], "outcome": "unknown"}
        with connect(self.db) as db:
            with self.assertRaisesRegex(ValueError, "invalid task outcome"):
                _apply_queue_event(db, invalid)
            wrong_region = dict(base)
            wrong_region["stream_id"] = "semantic-expansion-region-999"
            with self.assertRaisesRegex(ValueError, "stream does not match"):
                _apply_queue_event(db, wrong_region)
            bad_precondition = dict(base)
            bad_precondition["precondition"] = {
                **base["precondition"], "unexpected": True,
            }
            with self.assertRaisesRegex(ValueError, "invalid task-outcome event precondition"):
                _apply_queue_event(db, bad_precondition)
        self.assertEqual(batch_task_rows(self.db, "BATCH-CONTRACT")[0]["outcome"], "pending")

    def test_batch_finalization_event_rejects_wrong_region_stream(self):
        create_batch_run(self.db, "BATCH-FINAL-REGION", ["EXP-1"])
        stream_id = "semantic-expansion-region-225"
        event = self.queue_journal.events[stream_id][-1]
        finalize_batch_run(self.db, "BATCH-FINAL-REGION")
        event = self.queue_journal.events[stream_id][-1]
        wrong_region = dict(event)
        wrong_region["stream_id"] = "semantic-expansion-region-999"
        with connect(self.db) as db:
            with self.assertRaisesRegex(ValueError, "stream does not match"):
                _apply_queue_event(db, wrong_region)
            self.assertEqual(
                db.execute(
                    "SELECT status FROM pipeline_runs WHERE run_id='BATCH-FINAL-REGION'"
                ).fetchone()["status"],
                "partial",
            )


    def test_repeated_same_batch_creation_is_idempotent(self):
        create_batch_run(self.db, "BATCH-RETRY-CREATE", ["EXP-1"])
        stream_id = "semantic-expansion-region-225"
        before = len(self.queue_journal.events[stream_id])
        create_batch_run(self.db, "BATCH-RETRY-CREATE", ["EXP-1"])
        self.assertEqual(len(self.queue_journal.events[stream_id]), before)
        rows = batch_task_rows(self.db, "BATCH-RETRY-CREATE")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["outcome"], "pending")

    def test_running_batch_exclusively_claims_task_until_finalization(self):
        create_batch_run(self.db, "BATCH-CLAIM-1", ["EXP-1"])
        with self.assertRaisesRegex(ValueError, "already claimed by running batch"):
            create_batch_run(self.db, "BATCH-CLAIM-2", ["EXP-1"])
        self.assertEqual(batch_task_rows(self.db, "BATCH-CLAIM-1")[0]["outcome"], "pending")
        with connect(self.db) as db:
            second = db.execute(
                "SELECT 1 FROM pipeline_runs WHERE run_id='BATCH-CLAIM-2'"
            ).fetchone()
        self.assertIsNone(second)

        finalize_batch_run(self.db, "BATCH-CLAIM-1")
        # A finalized failed/pending batch no longer owns the task. The next
        # batch can safely attempt restore-first recovery.
        create_batch_run(self.db, "BATCH-CLAIM-3", ["EXP-1"])
        self.assertEqual(batch_task_rows(self.db, "BATCH-CLAIM-3")[0]["outcome"], "pending")

    def test_batch_created_replay_rejects_task_claimed_by_another_running_batch(self):
        create_batch_run(self.db, "BATCH-REPLAY-CLAIM-1", ["EXP-1"])
        event = {
            "event_type": "batch_created",
            "stream_id": "semantic-expansion-region-225",
            "recorded_at": "2026-01-02T00:00:00Z",
            "payload": {
                "batch_run_id": "BATCH-REPLAY-CLAIM-2",
                "task_ids": ["EXP-1"],
            },
            "precondition": {
                "task_status_in": ["pending", "queued", "failed", "collected"],
                "batch_id_absent_or_same_task_set": True,
            },
        }
        with connect(self.db) as db:
            with self.assertRaisesRegex(ValueError, "already claimed by running batch"):
                _apply_queue_event(db, event)
            self.assertIsNone(db.execute(
                "SELECT 1 FROM pipeline_runs WHERE run_id='BATCH-REPLAY-CLAIM-2'"
            ).fetchone())
        self.assertEqual(batch_task_rows(self.db, "BATCH-REPLAY-CLAIM-1")[0]["outcome"], "pending")


if __name__ == "__main__":
    unittest.main()
