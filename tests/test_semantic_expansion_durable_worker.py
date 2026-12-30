from __future__ import annotations

import tempfile
import unittest
from unittest.mock import patch

from tests.queue_journal_test_utils import LocalQueueJournal, seed_task_enqueue_journal
from pathlib import Path

from common.database import connect, initialize_database
from scripts.collectors.semantic_expansion_durable_worker import process_pending_tasks_durable
from scripts.storage.task_errors import TaskInfrastructureError
from scripts.storage.task_recovery import task_collection_run_id
from scripts.storage.task_result_store import (
    mark_v2_task_attempt_started, record_v2_task_request_event, stage_v2_task_result,
)
from scripts.storage.task_release_namespace import v2_intent_run_id, v2_result_run_id
from scripts.storage.wordstat_task_adapters import build_wordstat_task_callbacks
from tests.test_github_release_store import FakeGh

CSV = (
    "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n"
    "metal desk;metal desk base;42\n"
)
EMPTY_CSV = "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n"


class DurableSemanticExpansionWorkerTests(unittest.TestCase):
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
        self.queue_read_patch = patch(
            "scripts.collectors.semantic_expansion_durable_worker.read_queue_events",
            side_effect=lambda repo, stream_id: self.queue_journal.events.get(stream_id, []),
        )
        self.queue_read_patch.start()
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.db = self.root / "registry.sqlite"
        initialize_database(self.db)
        with connect(self.db) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('SOURCE','wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')"
            )
            for index in range(1, 4):
                keyword_id = f"KW-{index}"
                db.execute(
                    "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                    "VALUES (?, ?, ?, '2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                    (keyword_id, f"query {index}", f"metal desk {index}"),
                )
                db.execute(
                    "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,"
                    "status,priority,source_collection_run_id,created_at,updated_at) "
                    "VALUES (?, ?, '225',1,?,'pending',?,?, '2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                    (f"EXP-{index}", keyword_id, keyword_id, 10-index, "SOURCE"),
                )
        seed_task_enqueue_journal(
            self.db, "Metallianoru/scripts", self.queue_journal,
        )
        self.queue_journal.repositories.clear()
        self.durable = {}
        self.events = []
        self.fail_restore = False
        self.gh = FakeGh()

    def start_v2(self, task_id):
        return mark_v2_task_attempt_started(
            "owner/repo", task_id, self.gh,
            provenance={
                "region_id": "225",
                "collected_at": "2026-12-30T12:00:00+00:00",
                "source_file": f"wordstat-task-{task_id}.csv",
            },
        )

    def tearDown(self):
        self.queue_read_patch.stop()
        self.queue_read_catalog_patch.stop()
        self.queue_journal_patch.stop()
        self.temp.cleanup()

    def callbacks_factory(self, **kwargs):
        phrases = {}
        def bind(tasks):
            phrases.update({task["task_id"]: task["display_query"] for task in tasks})
        def restore(task_id, destination):
            self.events.append(("restore", task_id))
            if self.fail_restore:
                raise TaskInfrastructureError("paid attempt marker has no result")
            if task_id not in self.durable:
                return None
            destination.mkdir(parents=True, exist_ok=True)
            path = destination / "restored.csv"
            path.write_bytes(self.durable[task_id])
            return path
        def collect(task_id, destination):
            self.events.append(("collect", task_id, phrases[task_id]))
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(EMPTY_CSV if task_id == "EXP-2" else CSV, encoding="utf-8")
            return destination
        def stage(task_id, source):
            self.events.append(("stage", task_id))
            self.durable[task_id] = source.read_bytes()
        def importer(run_id, source, durable_task=None):
            self.events.append(("import", run_id))
            with connect(self.db) as db:
                db.execute(
                    "INSERT OR IGNORE INTO pipeline_runs(run_id,stage,status,started_at,finished_at,config_json) "
                    "VALUES (?,'wordstat_collection','succeeded','2026-01-01T00:00:00Z',"
                    "'2026-01-01T00:00:01Z','{}')",
                    (run_id,),
                )
        def preflight(tasks):
            self.events.append(("preflight", [task["task_id"] for task in tasks]))

        return {
            "bind_tasks": bind,
            "preflight_restore": preflight,
            "restore_result": restore,
            "collect_result": collect,
            "stage_result": stage,
            "import_result": importer,
        }

    def run_worker(self, **kwargs):
        return process_pending_tasks_durable(
            db_path=self.db,
            repo="owner/repo",
            region_id="225",
            source_run_id="SOURCE",
            max_tasks=kwargs.pop("max_tasks", 2),
            phrases_per_topic=2000,
            output_dir=self.root / "out",
            batch_run_id="BATCH-TEST",
            callbacks_factory=self.callbacks_factory,
            **kwargs,
        )

    def test_source_run_filter_includes_existing_task_with_new_lineage(self):
        from scripts.storage.observation_catalog import register_partition

        with connect(self.db) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('NEW-SOURCE','wordstat_collection','succeeded','2026-01-02T00:00:00Z','{}')"
            )
            register_partition(
                db, partition_id="partition-new-source", run_id="NEW-SOURCE",
                file_name="new-source.sqlite", schema_version=1, row_count=1,
                sha256="a" * 64, storage_locator="github-release://new-source",
                verified_at="2026-01-02T00:00:00Z",
                observation_records=[("OBS-NEW-SOURCE", "KW-1", "225")],
            )
            db.execute(
                "INSERT INTO semantic_expansion_lineage("
                "task_id,parent_keyword_id,source_observation_id,root_keyword_id,depth,source_run_id,created_at"
                ") VALUES ('EXP-1','KW-1','OBS-NEW-SOURCE','KW-1',1,'NEW-SOURCE','2026-01-02T00:00:00Z')"
            )

        with (
            patch("scripts.collectors.semantic_expansion_durable_worker.verify_successful_task_lineage"),
            patch("scripts.storage.task_run_catalog._verify_lineage_before_success_transition"),
        ):
            result = process_pending_tasks_durable(
                db_path=self.db,
                repo="owner/repo",
                region_id="225",
                source_run_id="NEW-SOURCE",
                max_tasks=1,
                phrases_per_topic=2000,
                output_dir=self.root / "new-source-out",
                batch_run_id="BATCH-NEW-SOURCE",
                callbacks_factory=self.callbacks_factory,
            )

        self.assertEqual(result["status"], "succeeded", result)
        self.assertEqual(result["selected"], 1)
        self.assertEqual(
            [event[1] for event in self.events if event[0] == "collect"],
            ["EXP-1"],
        )
        self.assertEqual(result["pending_after_run"], 0)

    def test_new_tasks_are_staged_before_import_and_marked_collected(self):
        result = self.run_worker()
        self.assertEqual(result["status"], "succeeded", result)
        self.assertEqual(result["selected"], 2)
        self.assertEqual(result["collected"], 2)
        self.assertEqual(result["restored"], 0)
        self.assertEqual(result["pending_after_run"], 1)
        self.assertLess(
            next(i for i, event in enumerate(self.events) if event[0] == "stage"),
            next(i for i, event in enumerate(self.events) if event[0] == "import"),
        )
        with connect(self.db) as db:
            statuses = {
                row["task_id"]: row["status"]
                for row in db.execute("SELECT task_id,status FROM semantic_expansion_tasks")
            }
        self.assertEqual(statuses, {"EXP-1": "collected", "EXP-2": "collected", "EXP-3": "pending"})

    def test_preflight_covers_failed_tasks_outside_max_tasks_slice(self):
        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='failed' WHERE task_id='EXP-3'"
            )
        result = self.run_worker(max_tasks=1)
        self.assertEqual(result["selected"], 1)
        self.assertEqual(self.events[0], ("preflight", ["EXP-1", "EXP-2", "EXP-3"]))
        self.assertEqual(self.events[1], ("preflight", ["EXP-1", "EXP-2", "EXP-3"]))
        self.assertEqual(self.events[2][0], "restore")

    def test_preflight_includes_collected_tasks_for_rate_limit_recovery(self):
        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='collected' WHERE task_id='EXP-3'"
            )
        result = self.run_worker(max_tasks=1)
        self.assertEqual(result["selected"], 1)
        self.assertEqual(self.events[0], ("preflight", ["EXP-1", "EXP-2", "EXP-3"]))
        self.assertEqual(self.events[1], ("preflight", ["EXP-1", "EXP-2", "EXP-3"]))
        self.assertEqual(self.events[2][0], "restore")

    def test_existing_durable_result_restores_without_collecting(self):
        self.durable["EXP-1"] = CSV.encode()
        result = self.run_worker(max_tasks=1)
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["restored"], 1)
        self.assertEqual(result["collected"], 0)
        self.assertFalse(any(event[0] == "collect" for event in self.events))
        self.assertEqual(result["pending_after_run"], 2)

    def test_ambiguous_paid_attempt_pauses_without_recollecting(self):
        self.fail_restore = True
        result = self.run_worker()
        self.assertEqual(result["status"], "partial")
        self.assertTrue(result["paused"])
        self.assertEqual(result["collected"], 0)
        self.assertFalse(any(event[0] == "collect" for event in self.events))
        self.assertEqual(result["pending_after_run"], 3)

    def test_failed_task_is_retried_by_worker_restore_first(self):
        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='failed' WHERE task_id='EXP-1'"
            )
        result = self.run_worker(max_tasks=1)
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["selected"], 1)
        self.assertEqual(result["collected"], 1)
        self.assertEqual(
            [event[1] for event in self.events if event[0] == "collect"],
            ["EXP-1"],
        )
        with connect(self.db) as db:
            status = db.execute(
                "SELECT status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()["status"]
        self.assertEqual(status, "collected")

    def test_failed_task_with_pending_v2_intent_never_recollects(self):
        self.start_v2('EXP-1')
        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='failed' WHERE task_id='EXP-1'"
            )
        result = self.run_real_worker(max_tasks=1, batch_id="BATCH-FAILED-AMBIGUOUS")
        self.assertEqual(result["status"], "partial")
        self.assertTrue(result["paused"])
        self.assertFalse(any(event[0] == "paid_call" for event in self.events))
        with connect(self.db) as db:
            status = db.execute(
                "SELECT status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()["status"]
        self.assertEqual(status, "failed")

    def test_empty_queue_does_not_create_batch_run(self):
        with connect(self.db) as db:
            db.execute("UPDATE semantic_expansion_tasks SET status='collected'")
        result = self.run_worker()
        self.assertEqual(result["status"], "empty")
        self.assertIsNone(result["batch_run_id"])


    def real_callbacks_factory(self, **kwargs):
        def collector(topics, region, limit, destination, db_path, before_request=None, on_request_reserved=None):
            if before_request:
                before_request()
            if on_request_reserved:
                on_request_reserved("req-EXP-1", 1700000001.0)
            self.events.append(("paid_call", topics[0]))
            Path(destination).write_text(CSV, encoding="utf-8")
        def importer(path, db_path, region, run_id, allow_empty=False, durable_task=None):
            self.events.append((
                "import",
                run_id,
                "wordstat-" + v2_intent_run_id("EXP-1") in self.gh.releases,
                "wordstat-" + v2_result_run_id("EXP-1") in self.gh.releases,
                "request-event-00000001.json" in self.gh.releases["wordstat-" + v2_intent_run_id("EXP-1")],
            ))
            with connect(self.db) as db:
                db.execute(
                    "INSERT OR IGNORE INTO pipeline_runs(run_id,stage,status,started_at,finished_at,config_json) "
                    "VALUES (?,'wordstat_collection','succeeded','2026-01-01T00:00:00Z',"
                    "'2026-01-01T00:00:01Z','{}')",
                    (run_id,),
                )
        return build_wordstat_task_callbacks(
            **kwargs, collector=collector, importer=importer, runner=self.gh
        )

    def run_real_worker(self, max_tasks=1, batch_id=None):
        return process_pending_tasks_durable(
            db_path=self.db,
            repo="owner/repo",
            region_id="225",
            source_run_id="SOURCE",
            max_tasks=max_tasks,
            phrases_per_topic=2000,
            output_dir=self.root / "real-out",
            batch_run_id=batch_id or f"BATCH-REAL-{max_tasks}",
            callbacks_factory=self.real_callbacks_factory,
        )

    def test_real_adapters_persist_intent_and_result_before_import(self):
        result = self.run_real_worker()
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["collected"], 1)
        self.assertEqual(
            self.events,
            [
                ("paid_call", "metal desk 1"),
                (
                    "import",
                    task_collection_run_id("EXP-1"),
                    True,
                    True,
                    True,
                ),
            ],
        )


    def test_real_adapter_rehydrates_rate_limiter_after_registry_rollback(self):
        first = self.run_real_worker()
        self.assertEqual(first["status"], "succeeded", first)
        with connect(self.db) as db:
            db.execute("PRAGMA foreign_keys=OFF")
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='pending' WHERE task_id='EXP-1'"
            )
            child_run_id = task_collection_run_id("EXP-1")
            db.execute("DELETE FROM pipeline_events WHERE run_id=?", (child_run_id,))
            db.execute("DELETE FROM pipeline_runs WHERE run_id=?", (child_run_id,))
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("DELETE FROM api_request_log")
        self.events.clear()
        second = self.run_real_worker(batch_id="BATCH-REAL-RESTORE")
        self.assertEqual(second["status"], "succeeded", second)
        self.assertEqual(second["restored"], 1)
        self.assertFalse(any(event[0] == "paid_call" for event in self.events))
        with connect(self.db) as db:
            row = db.execute(
                "SELECT request_id,service,requested_at FROM api_request_log"
            ).fetchone()
        self.assertEqual(
            tuple(row),
            ("req-EXP-1", "yandex_wordstat", 1700000001.0),
        )

    def test_real_preflight_restores_unselected_task_events_before_paid_call(self):
        self.start_v2('EXP-3')
        record_v2_task_request_event(
            "owner/repo", "EXP-3", "req-EXP-3", 1700000000.0, runner=self.gh,
        )
        result = self.run_real_worker(max_tasks=1, batch_id="BATCH-REAL-PREFLIGHT")
        self.assertEqual(result["status"], "succeeded", result)
        with connect(self.db) as db:
            rows = db.execute(
                "SELECT request_id,requested_at FROM api_request_log ORDER BY requested_at"
            ).fetchall()
        # The unselected task's history is restored before collection, and
        # the selected task's newly reserved request is then recorded as well.
        self.assertEqual([tuple(row) for row in rows], [
            ("req-EXP-3", 1700000000.0),
            ("req-EXP-1", 1700000001.0),
        ])
        paid_index = next(i for i, event in enumerate(self.events) if event[0] == "paid_call")
        self.assertEqual(paid_index, 0)
    def test_real_adapters_restore_result_without_paid_recollection(self):
        source = self.root / "pre-staged.csv"
        source.write_text(CSV, encoding="utf-8")
        self.start_v2('EXP-1')
        stage_v2_task_result('owner/repo', 'EXP-1', source, self.gh)
        result = self.run_real_worker()
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["restored"], 1)
        self.assertFalse(any(event[0] == "paid_call" for event in self.events))

    def test_real_adapters_pause_on_intent_marker_without_result(self):
        self.start_v2('EXP-1')
        result = self.run_real_worker()
        self.assertEqual(result["status"], "partial")
        self.assertTrue(result["paused"])
        self.assertFalse(any(event[0] == "paid_call" for event in self.events))

    def test_replays_enqueue_and_success_when_registry_snapshot_predates_task(self):
        from scripts.storage.queue_journal_schema import build_queue_event

        with connect(self.db) as db:
            db.execute(
                "INSERT INTO keyword_observations(observation_id,keyword_id,run_id,base_phrase,region_id,impressions,collected_at) "
                "VALUES ('OBS-1','KW-1','SOURCE','metal desk','225',10,'2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO observation_index(observation_id,keyword_id,region_id,run_id,partition_id) "
                "VALUES ('OBS-1','KW-1','225','SOURCE','partition-enqueue-SOURCE-225')"
            )
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='filtered' WHERE task_id IN ('EXP-2','EXP-3')"
            )
            db.execute("DELETE FROM semantic_expansion_lineage WHERE task_id='EXP-1'")
            db.execute("DELETE FROM semantic_expansion_tasks WHERE task_id='EXP-1'")
            db.execute(
                "DELETE FROM semantic_expansion_queue_journal_cursors "
                "WHERE stream_id='semantic-expansion-region-225'"
            )

        stream_id = "semantic-expansion-region-225"
        recorded = [
            "2026-01-02T00:00:00Z",
            "2026-01-02T00:00:01Z",
            "2026-01-02T00:00:02Z",
        ]
        task = {
            "task_id": "EXP-1",
            "keyword_id": "KW-1",
            "region_id": "225",
            "depth": 1,
            "root_keyword_id": "KW-1",
            "status": "pending",
            "priority": 10,
            "max_impressions": 10,
            "source_collection_run_id": "SOURCE",
            "created_at": recorded[0],
            "updated_at": recorded[0],
            "create_task": True,
            "lineage": [{
                "parent_keyword_id": "KW-1",
                "source_observation_id": "OBS-1",
                "root_keyword_id": "KW-1",
                "depth": 1,
                "source_run_id": "SOURCE",
                "created_at": recorded[0],
            }],
        }
        events = []
        definitions = [
            ("tasks_enqueued", "enqueue-1", {
                "region_id": "225", "task_ids": ["EXP-1"], "keywords": [], "tasks": [task],
            }, {"region_id": "225", "source_run_id": "SOURCE"}),
            ("batch_created", "batch-created:BATCH-RECOVER", {
                "batch_run_id": "BATCH-RECOVER", "task_ids": ["EXP-1"],
            }, {
                "task_status_in": ["pending", "queued", "failed", "collected"],
                "batch_id_absent_or_same_task_set": True,
            }),
            ("task_outcome_recorded", "success-1", {
                "batch_run_id": "BATCH-RECOVER", "task_id": "EXP-1",
                "outcome": "restored", "task_run_id": task_collection_run_id("EXP-1"),
                "error": None, "update_task_status": True,
            }, {"previous_outcome": "pending", "previous_recorded_at": recorded[1]}),
        ]
        previous_hash = "0" * 64
        for sequence, ((event_type, event_id, payload, precondition), timestamp) in enumerate(
            zip(definitions, recorded), 1
        ):
            event = build_queue_event(
                stream_id=stream_id, sequence=sequence, event_id=event_id,
                event_type=event_type, recorded_at=timestamp, payload=payload,
                precondition=precondition, previous_event_hash=previous_hash,
            )
            events.append(event)
            previous_hash = event["event_hash"]
        self.queue_journal.events[stream_id] = events
        self.durable["EXP-1"] = CSV.encode("utf-8")

        result = process_pending_tasks_durable(
            db_path=self.db,
            repo="owner/repo",
            region_id="225",
            source_run_id="SOURCE",
            max_tasks=1,
            phrases_per_topic=2000,
            output_dir=self.root / "replay-out",
            batch_run_id="BATCH-RECOVER",
            callbacks_factory=self.callbacks_factory,
        )

        self.assertEqual(result["status"], "empty")
        with connect(self.db) as db:
            task_row = db.execute(
                "SELECT status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
            child = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id=?",
                (task_collection_run_id("EXP-1"),),
            ).fetchone()
            cursor = db.execute(
                "SELECT sequence FROM semantic_expansion_queue_journal_cursors WHERE stream_id=?",
                (stream_id,),
            ).fetchone()
        self.assertEqual(task_row["status"], "collected")
        self.assertEqual(child["status"], "succeeded")
        self.assertEqual(cursor["sequence"], 4)
        self.assertFalse(any(event[0] == "collect" for event in self.events))

    def test_sequential_worker_run_recovers_imported_task_without_recollection(self):
        # Simulate a crash after the child result was imported but before the
        # parent batch success event could be recorded.
        with patch(
            "scripts.storage.batch_orchestrator.record_batch_task_success",
            side_effect=RuntimeError("simulated crash before batch outcome journal"),
        ):
            with self.assertRaisesRegex(Exception, "simulated crash"):
                self.run_worker(max_tasks=1)

        self.assertIn("EXP-1", self.durable)
        self.assertEqual(
            [event[1] for event in self.events if event[0] == "collect"],
            ["EXP-1"],
        )
        with connect(self.db) as db:
            child = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id=?",
                (task_collection_run_id("EXP-1"),),
            ).fetchone()
            parent = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-TEST'"
            ).fetchone()
        self.assertEqual(child["status"], "succeeded")
        self.assertEqual(parent["status"], "running")

        second = process_pending_tasks_durable(
            db_path=self.db,
            repo="owner/repo",
            region_id="225",
            source_run_id="SOURCE",
            max_tasks=2,
            phrases_per_topic=2000,
            output_dir=self.root / "second-out",
            batch_run_id="BATCH-TEST-SECOND",
            callbacks_factory=self.callbacks_factory,
        )
        self.assertEqual(second["status"], "succeeded")
        collected_ids = [event[1] for event in self.events if event[0] == "collect"]
        self.assertEqual(collected_ids, ["EXP-1", "EXP-2", "EXP-3"])
        self.assertEqual(collected_ids.count("EXP-1"), 1)
        with connect(self.db) as db:
            old_parent = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-TEST'"
            ).fetchone()
            task = db.execute(
                "SELECT status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
        self.assertEqual(old_parent["status"], "succeeded")
        self.assertEqual(task["status"], "collected")

    def test_worker_replays_published_success_outcome_after_crash_before_sqlite_apply(self):
        # The durable event reaches the remote journal, but the process dies
        # before applying the domain mutation or advancing the local cursor.
        from scripts.storage.queue_journal_schema import build_queue_event

        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='collected' WHERE task_id IN ('EXP-2','EXP-3')"
            )

        def publish_then_crash(**kwargs):
            if (
                kwargs["event_type"] != "task_outcome_recorded"
                or kwargs.get("payload", {}).get("outcome") not in {"collected", "restored"}
            ):
                return self.queue_journal.append(**kwargs)
            stream = self.queue_journal.events.setdefault(kwargs["stream_id"], [])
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
            raise SystemExit("simulated process crash after durable publication")

        with patch(
            "scripts.storage.queue_journal_service.append_and_replay_queue_event",
            side_effect=publish_then_crash,
        ):
            with self.assertRaisesRegex(SystemExit, "after durable publication"):
                self.run_worker(max_tasks=1)

        stream_id = "semantic-expansion-region-225"
        self.assertEqual(len(self.queue_journal.events[stream_id]), 3)
        with connect(self.db) as db:
            association = db.execute(
                "SELECT outcome, task_run_id FROM semantic_expansion_batch_tasks "
                "WHERE batch_run_id='BATCH-TEST' AND task_id='EXP-1'"
            ).fetchone()
            cursor = db.execute(
                "SELECT sequence FROM semantic_expansion_queue_journal_cursors "
                "WHERE stream_id=?", (stream_id,)
            ).fetchone()
            child = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id=?",
                (task_collection_run_id("EXP-1"),),
            ).fetchone()
        self.assertEqual(association["outcome"], "pending")
        self.assertIsNone(association["task_run_id"])
        self.assertEqual(cursor["sequence"], 2)
        self.assertEqual(child["status"], "succeeded")

        # A fresh worker sees the already-published event, replays it, and
        # continues with other pending tasks without collecting EXP-1 again.
        second = process_pending_tasks_durable(
            db_path=self.db,
            repo="owner/repo",
            region_id="225",
            source_run_id="SOURCE",
            max_tasks=2,
            phrases_per_topic=2000,
            output_dir=self.root / "published-replay-out",
            batch_run_id="BATCH-TEST-SECOND",
            callbacks_factory=self.callbacks_factory,
        )
        # Startup recovery finalizes the prior batch; this invocation has no new work.
        self.assertEqual(second["status"], "empty")
        self.assertEqual(
            [event[1] for event in self.events if event[0] == "collect"],
            ["EXP-1"],
        )
        self.assertEqual(
            [event[1] for event in self.events if event[0] == "collect"].count("EXP-1"),
            1,
        )
        with connect(self.db) as db:
            association = db.execute(
                "SELECT outcome, task_run_id FROM semantic_expansion_batch_tasks "
                "WHERE batch_run_id='BATCH-TEST' AND task_id='EXP-1'"
            ).fetchone()
            cursor = db.execute(
                "SELECT sequence FROM semantic_expansion_queue_journal_cursors "
                "WHERE stream_id=?", (stream_id,)
            ).fetchone()
            parent = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-TEST'"
            ).fetchone()
        self.assertEqual(association["outcome"], "collected")
        self.assertEqual(association["task_run_id"], task_collection_run_id("EXP-1"))
        # The task outcome and batch finalization were both replayed.
        self.assertEqual(cursor["sequence"], 4)
        self.assertEqual(parent["status"], "succeeded")

    def test_worker_reconciles_interrupted_running_batch_before_new_selection(self):
        from scripts.storage.task_run_catalog import create_batch_run, batch_task_rows

        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='collected' WHERE task_id IN ('EXP-2','EXP-3')"
            )
        create_batch_run(self.db, "BATCH-INTERRUPTED-STARTUP", ["EXP-1"])
        child_run_id = task_collection_run_id("EXP-1")
        with connect(self.db) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES (?,'wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')",
                (child_run_id,),
            )

        result = self.run_worker(max_tasks=1)
        self.assertEqual(result["status"], "empty")
        self.assertEqual(batch_task_rows(self.db, "BATCH-INTERRUPTED-STARTUP")[0]["outcome"], "restored")
        with connect(self.db) as db:
            parent = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='BATCH-INTERRUPTED-STARTUP'"
            ).fetchone()
        self.assertEqual(parent["status"], "succeeded")
        self.assertFalse(any(event[0] == "collect" for event in self.events))

    def test_batch_id_uses_workflow_run_and_attempt_when_available(self):
        from unittest.mock import patch
        with patch.dict("os.environ", {"GITHUB_RUN_ID":"12345", "GITHUB_RUN_ATTEMPT":"2"}):
            from scripts.collectors.semantic_expansion_durable_worker import _batch_run_id
            self.assertEqual(_batch_run_id(["EXP-1"]), "WORDSTAT-BATCH-12345-2")


    def test_completed_workflow_attempt_releases_orphaned_pending_batch_claim(self):
        import json
        import subprocess
        from scripts.collectors.semantic_expansion_durable_worker import (
            _finalize_completed_workflow_batches,
        )
        from scripts.storage.task_run_catalog import create_batch_run, batch_task_rows

        batch_id = "WORDSTAT-BATCH-12345-2"
        create_batch_run(self.db, batch_id, ["EXP-1"])

        def completed_runner(command, **kwargs):
            self.assertEqual(command, ["gh", "api", "repos/owner/repo/actions/runs/12345"])
            return subprocess.CompletedProcess(
                command, 0,
                stdout=json.dumps({
                    "id": 12345, "run_attempt": 2,
                    "status": "completed", "conclusion": "failure",
                }),
                stderr="",
            )

        finalized = _finalize_completed_workflow_batches(
            self.db, "owner/repo", "225", runner=completed_runner,
        )
        self.assertEqual(finalized, [batch_id])
        self.assertEqual(batch_task_rows(self.db, batch_id)[0]["outcome"], "pending")
        with connect(self.db) as db:
            parent = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id=?", (batch_id,)
            ).fetchone()
        self.assertEqual(parent["status"], "partial")

        # The old attempt no longer owns the task; a fresh batch may retry it.
        create_batch_run(self.db, "BATCH-AFTER-ABANDON", ["EXP-1"])
        self.assertEqual(batch_task_rows(self.db, "BATCH-AFTER-ABANDON")[0]["outcome"], "pending")

    def test_active_or_older_workflow_attempt_does_not_release_batch_claim(self):
        import json
        import subprocess
        from scripts.collectors.semantic_expansion_durable_worker import (
            _finalize_completed_workflow_batches,
        )
        from scripts.storage.task_run_catalog import create_batch_run

        batch_id = "WORDSTAT-BATCH-12346-2"
        create_batch_run(self.db, batch_id, ["EXP-1"])

        for metadata in (
            {"id": 12346, "run_attempt": 2, "status": "in_progress", "conclusion": None},
            {"id": 12346, "run_attempt": 1, "status": "completed", "conclusion": "failure"},
        ):
            def runner(command, **kwargs):
                return subprocess.CompletedProcess(command, 0, stdout=json.dumps(metadata), stderr="")
            self.assertEqual(
                _finalize_completed_workflow_batches(
                    self.db, "owner/repo", "225", runner=runner,
                ),
                [],
            )
        with self.assertRaisesRegex(ValueError, "already claimed by running batch"):
            create_batch_run(self.db, "BATCH-MUST-NOT-STEAL", ["EXP-1"])

    def test_newer_workflow_attempt_releases_superseded_attempt_claim(self):
        import json
        import subprocess
        from scripts.collectors.semantic_expansion_durable_worker import (
            _finalize_completed_workflow_batches,
        )
        from scripts.storage.task_run_catalog import create_batch_run, batch_task_rows

        old_batch = "WORDSTAT-BATCH-12347-1"
        create_batch_run(self.db, old_batch, ["EXP-1"])

        def newer_attempt_runner(command, **kwargs):
            return subprocess.CompletedProcess(
                command, 0,
                stdout=json.dumps({
                    "id": 12347, "run_attempt": 2,
                    "status": "in_progress", "conclusion": None,
                }),
                stderr="",
            )

        self.assertEqual(
            _finalize_completed_workflow_batches(
                self.db, "owner/repo", "225", runner=newer_attempt_runner,
            ),
            [old_batch],
        )
        self.assertEqual(batch_task_rows(self.db, old_batch)[0]["outcome"], "pending")
        create_batch_run(self.db, "BATCH-NEW-ATTEMPT", ["EXP-1"])


if __name__ == "__main__":
    unittest.main()
