from __future__ import annotations

import tempfile
import unittest
from unittest.mock import patch

from tests.queue_journal_test_utils import LocalQueueJournal, seed_task_enqueue_journal
from pathlib import Path

from common.database import connect, initialize_database
from scripts.storage.batch_orchestrator import BatchCatalogError, process_task_batch
from scripts.storage.task_recovery import task_collection_run_id
from scripts.storage.task_run_catalog import batch_task_rows

CSV = (
    "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n"
    "metal table;metal table base;42\n"
)


class BatchOrchestratorTests(unittest.TestCase):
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
        self.root = Path(self.temp.name)
        self.db = self.root / "registry.sqlite"
        initialize_database(self.db)
        with connect(self.db) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('SOURCE','wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')"
            )
            for index in (1, 2):
                keyword_id = f"KW-{index}"
                db.execute(
                    "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                    "VALUES (?, ?, ?, '2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                    (keyword_id, f"query {index}", f"query {index}"),
                )
                db.execute(
                    "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,"
                    "status,priority,source_collection_run_id,created_at,updated_at) "
                    "VALUES (?, ?, '225',1,?,'pending',1,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                    (f"EXP-{index}", keyword_id, keyword_id),
                )
        seed_task_enqueue_journal(
            self.db, "Metallianoru/scripts", self.queue_journal,
        )
        self.queue_journal.repositories.clear()
        self.tasks = [{"task_id": "EXP-1"}, {"task_id": "EXP-2"}]
        self.durable: dict[str, bytes] = {}
        self.collect_calls: list[str] = []

    def tearDown(self):
        self.queue_read_catalog_patch.stop()
        self.queue_journal_patch.stop()
        self.temp.cleanup()

    def restore(self, task_id, destination):
        if task_id not in self.durable:
            return None
        destination.mkdir(parents=True, exist_ok=True)
        path = destination / f"{task_id}.csv"
        path.write_bytes(self.durable[task_id])
        return path

    def collect(self, task_id, destination):
        self.collect_calls.append(task_id)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(CSV, encoding="utf-8")
        return destination

    def stage(self, task_id, source):
        self.durable[task_id] = source.read_bytes()

    def importer(self, run_id, source):
        with connect(self.db) as db:
            db.execute(
                "INSERT OR IGNORE INTO pipeline_runs(run_id,stage,status,started_at,finished_at,config_json) "
                "VALUES (?,'wordstat_collection','succeeded','2026-01-01T00:00:00Z',"
                "'2026-01-01T00:00:01Z','{}')",
                (run_id,),
            )

    def run_batch(self, batch_id, tasks=None, **kwargs):
        return process_task_batch(
            self.db, batch_id, tasks or self.tasks, self.root / "output",
            restore_result=self.restore,
            collect_result=self.collect,
            stage_result=self.stage,
            import_result=self.importer,
            **kwargs,
        )

    def test_all_batch_journal_writes_use_selected_repository(self):
        repo = "botsmanovavgmail/botseoru_engine"
        result = self.run_batch("BATCH-REPO-SCOPE", repo=repo)
        self.assertEqual(result["status"], "succeeded")
        self.assertTrue(self.queue_journal.repositories)
        self.assertEqual(set(self.queue_journal.repositories), {repo})

    def test_preflight_restores_all_ledgers_before_any_collection(self):
        order = []

        def preflight(tasks):
            order.append(("preflight", [task["task_id"] for task in tasks]))

        def collect(task_id, destination):
            order.append(("collect", task_id))
            return self.collect(task_id, destination)

        result = process_task_batch(
            self.db, "BATCH-PREFLIGHT", self.tasks, self.root / "output",
            restore_result=self.restore,
            collect_result=collect,
            stage_result=self.stage,
            import_result=self.importer,
            preflight_restore=preflight,
        )
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(order[0], ("preflight", ["EXP-1", "EXP-2"]))
        self.assertEqual([entry[0] for entry in order], [
            "preflight", "collect", "collect",
        ])

    def test_preflight_failure_stops_before_any_collection_or_batch_creation(self):
        def fail_preflight(tasks):
            raise RuntimeError("durable API history unavailable")

        with self.assertRaisesRegex(RuntimeError, "durable API history unavailable"):
            process_task_batch(
                self.db, "BATCH-PREFLIGHT-FAIL", self.tasks, self.root / "output",
                restore_result=self.restore,
                collect_result=self.collect,
                stage_result=self.stage,
                import_result=self.importer,
                preflight_restore=fail_preflight,
            )
        self.assertEqual(self.collect_calls, [])
        self.assertEqual(batch_task_rows(self.db, "BATCH-PREFLIGHT-FAIL"), [])
    def test_collection_stages_before_import_and_records_child(self):
        result = self.run_batch("BATCH-1", tasks=[self.tasks[0]])
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["counts"], {"collected": 1})
        self.assertEqual(self.collect_calls, ["EXP-1"])
        self.assertIn("EXP-1", self.durable)
        row = batch_task_rows(self.db, "BATCH-1")[0]
        self.assertEqual(row["outcome"], "collected")
        self.assertEqual(row["task_run_id"], task_collection_run_id("EXP-1"))
        with connect(self.db) as db:
            status = db.execute(
                "SELECT status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()["status"]
        self.assertEqual(status, "collected")

    def test_success_catalog_updates_are_atomic_and_protect_terminal_tasks(self):
        # A terminal queue status must not be overwritten even when a child
        # import exists; the batch association must remain pending as well.
        with connect(self.db) as db:
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='filtered' WHERE task_id='EXP-1'"
            )
            child_id = task_collection_run_id("EXP-1")
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES (?,'wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')",
                (child_id,),
            )
        with self.assertRaisesRegex(ValueError, "terminal semantic expansion task"):
            self.run_batch("BATCH-TERMINAL", tasks=[self.tasks[0]])
        self.assertEqual(batch_task_rows(self.db, "BATCH-TERMINAL"), [])
        self.assertEqual(self.collect_calls, [])
        with connect(self.db) as db:
            status = db.execute(
                "SELECT status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()["status"]
        self.assertEqual(status, "filtered")

    def test_task_failure_updates_queue_and_batch_ledger(self):
        def fail_first(task_id, destination):
            raise RuntimeError("collector failed")

        result = process_task_batch(
            self.db, "BATCH-ATOMIC-FAIL", [self.tasks[0]], self.root / "output",
            restore_result=self.restore,
            collect_result=fail_first,
            stage_result=self.stage,
            import_result=self.importer,
        )
        self.assertEqual(result["counts"], {"failed": 1})
        row = batch_task_rows(self.db, "BATCH-ATOMIC-FAIL")[0]
        self.assertEqual(row["outcome"], "failed")
        with connect(self.db) as db:
            status = db.execute(
                "SELECT status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()["status"]
        self.assertEqual(status, "failed")

    def test_catalog_failure_leaves_imported_task_recoverable(self):
        with patch(
            "scripts.storage.batch_orchestrator.record_batch_task_success",
            side_effect=RuntimeError("registry temporarily unavailable"),
        ):
            with self.assertRaises(BatchCatalogError):
                self.run_batch("BATCH-CATALOG", tasks=[self.tasks[0]])

        self.assertIn("EXP-1", self.durable)
        with connect(self.db) as db:
            task_status = db.execute(
                "SELECT status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()["status"]
            child = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id=?",
                (task_collection_run_id("EXP-1"),),
            ).fetchone()
        self.assertEqual(task_status, "pending")
        self.assertEqual(child["status"], "succeeded")
        self.assertEqual(batch_task_rows(self.db, "BATCH-CATALOG")[0]["outcome"], "pending")

        from scripts.storage.task_run_catalog import reconcile_pending_batch_links
        reconcile_pending_batch_links(self.db, repo="Metallianoru/scripts")
        recovered = self.run_batch("BATCH-RECOVER", tasks=[self.tasks[0]])
        self.assertEqual(recovered["status"], "succeeded")
        self.assertEqual(recovered["counts"], {"restored": 1})
        self.assertEqual(self.collect_calls, ["EXP-1"])

    def test_later_batch_restores_without_collecting_again(self):
        first = self.run_batch("BATCH-1", tasks=[self.tasks[0]])
        second = self.run_batch("BATCH-2", tasks=[self.tasks[0]])
        self.assertEqual(first["status"], "succeeded")
        self.assertEqual(second["status"], "succeeded")
        self.assertEqual(second["counts"], {"restored": 1})
        self.assertEqual(self.collect_calls, ["EXP-1"])

    def test_task_failure_is_recorded_and_other_tasks_continue(self):
        def fail_first(task_id, destination):
            if task_id == "EXP-1":
                raise RuntimeError("temporary collector failure")
            return self.collect(task_id, destination)

        result = process_task_batch(
            self.db, "BATCH-FAIL", self.tasks, self.root / "output",
            restore_result=self.restore,
            collect_result=fail_first,
            stage_result=self.stage,
            import_result=self.importer,
        )
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["counts"], {"collected": 1, "failed": 1})
        self.assertEqual([item["status"] for item in result["items"]], ["failed", "collected"])
        rows = {row["task_id"]: row for row in batch_task_rows(self.db, "BATCH-FAIL")}
        self.assertEqual(rows["EXP-1"]["outcome"], "failed")
        self.assertEqual(rows["EXP-2"]["outcome"], "collected")

    def test_failed_task_can_retry_successfully_in_a_later_batch(self):
        attempts = {"count": 0}

        def fail_once(task_id, destination):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RuntimeError("temporary collector failure")
            return self.collect(task_id, destination)

        first = process_task_batch(
            self.db, "BATCH-RETRY-1", [self.tasks[0]], self.root / "output",
            restore_result=self.restore,
            collect_result=fail_once,
            stage_result=self.stage,
            import_result=self.importer,
        )
        self.assertEqual(first["status"], "failed")
        self.assertEqual(first["counts"], {"failed": 1})
        second = process_task_batch(
            self.db, "BATCH-RETRY-2", [self.tasks[0]], self.root / "output",
            restore_result=self.restore,
            collect_result=fail_once,
            stage_result=self.stage,
            import_result=self.importer,
        )
        self.assertEqual(second["status"], "succeeded")
        self.assertEqual(second["counts"], {"collected": 1})
        self.assertEqual(batch_task_rows(self.db, "BATCH-RETRY-1")[0]["outcome"], "failed")
        self.assertEqual(batch_task_rows(self.db, "BATCH-RETRY-2")[0]["outcome"], "collected")

    def test_pause_keeps_current_and_remaining_tasks_pending(self):
        def pause_first(task_id, destination):
            raise RuntimeError("safety budget reached")

        result = process_task_batch(
            self.db, "BATCH-PAUSE", self.tasks, self.root / "output",
            restore_result=self.restore,
            collect_result=pause_first,
            stage_result=self.stage,
            import_result=self.importer,
            pause_on_error=lambda exc: "safety budget reached" in str(exc),
        )
        self.assertEqual(result["status"], "partial")
        self.assertTrue(result["paused"])
        self.assertEqual(result["unvisited"], ["EXP-2"])
        self.assertEqual(result["counts"], {"pending": 2})
        self.assertEqual(
            [row["outcome"] for row in batch_task_rows(self.db, "BATCH-PAUSE")],
            ["pending", "pending"],
        )


    def test_storage_failure_stops_batch_without_collecting_later_tasks(self):
        def fail_stage(task_id, source):
            raise OSError("release upload unavailable")

        result = process_task_batch(
            self.db, "BATCH-STORAGE-STOP", self.tasks, self.root / "output",
            restore_result=self.restore,
            collect_result=self.collect,
            stage_result=fail_stage,
            import_result=self.importer,
        )
        self.assertTrue(result["paused"])
        self.assertEqual(result["counts"], {"pending": 2})
        self.assertEqual(self.collect_calls, ["EXP-1"])
        rows = batch_task_rows(self.db, "BATCH-STORAGE-STOP")
        self.assertEqual([row["outcome"] for row in rows], ["pending", "pending"])

    def test_restore_failure_stops_batch_without_recollecting(self):
        def fail_restore(task_id, destination):
            raise PermissionError("GitHub release access denied")

        result = process_task_batch(
            self.db, "BATCH-RESTORE-STOP", self.tasks, self.root / "output",
            restore_result=fail_restore,
            collect_result=self.collect,
            stage_result=self.stage,
            import_result=self.importer,
        )
        self.assertTrue(result["paused"])
        self.assertEqual(result["counts"], {"pending": 2})
        self.assertEqual(self.collect_calls, [])

    def test_import_failure_stops_batch_and_keeps_durable_result(self):
        def fail_import(run_id, source):
            raise OSError("SQLite unavailable")

        result = process_task_batch(
            self.db, "BATCH-IMPORT-STOP", self.tasks, self.root / "output",
            restore_result=self.restore,
            collect_result=self.collect,
            stage_result=self.stage,
            import_result=fail_import,
        )
        self.assertTrue(result["paused"])
        self.assertEqual(result["counts"], {"pending": 2})
        self.assertIn("EXP-1", self.durable)
        self.assertEqual(self.collect_calls, ["EXP-1"])
        self.assertEqual(batch_task_rows(self.db, "BATCH-IMPORT-STOP")[0]["outcome"], "pending")


if __name__ == "__main__":
    unittest.main()


class PartitionedBatchActivationRetryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / "registry.sqlite"
        initialize_database(self.db)

    def tearDown(self):
        self.temp.cleanup()

    def test_verified_terminal_activation_does_not_record_duplicate_task_outcomes(self):
        import scripts.storage.batch_orchestrator as orchestrator

        preparation = {
            "status": "ready_for_partition_import",
            "prepared_task_ids": ["EXP-1"],
            "items": [{"task_id": "EXP-1", "source": "restored"}],
        }
        batch_import = {
            "status": "published_and_readback_verified",
            "batch_run_id": "BATCH-TERMINAL-RETRY",
            "snapshot_id": "snapshot-terminal-retry",
        }
        terminal_activation = {
            "status": "active_runtime_verified",
            "already_finalized_verified": True,
            "task_success_journaling_authorized": False,
        }
        with (
            patch(
                "scripts.storage.partitioned_runtime_lifecycle.activate_published_batch_snapshot",
                return_value=terminal_activation,
            ),
            patch.object(
                orchestrator, "record_batch_task_success",
                side_effect=AssertionError("must not append a duplicate task outcome"),
            ) as record_success,
            patch.object(
                orchestrator, "finalize_batch_run",
                return_value={
                    "run_id": "BATCH-TERMINAL-RETRY",
                    "status": "succeeded",
                    "counts": {"restored": 1},
                    "total": 1,
                },
            ) as finalize,
        ):
            result = orchestrator.activate_and_finalize_partitioned_task_batch(
                self.db,
                "BATCH-TERMINAL-RETRY",
                preparation,
                batch_import,
                repo="botsmanovavgmail/botseoru_engine",
                active_database=self.db,
                active_partition_dir=Path(self.temp.name) / "partitions",
                runner=lambda *args, **kwargs: None,
            )

        self.assertEqual(result["status"], "succeeded")
        self.assertTrue(result["idempotent_terminal_retry"])
        self.assertEqual(result["task_outcomes"], [])
        record_success.assert_not_called()
        finalize.assert_called_once_with(
            self.db, "BATCH-TERMINAL-RETRY",
            repo="botsmanovavgmail/botseoru_engine",
        )

    def test_activation_without_success_journaling_authority_fails_closed(self):
        import scripts.storage.batch_orchestrator as orchestrator

        preparation = {
            "status": "ready_for_partition_import",
            "prepared_task_ids": ["EXP-1"],
            "items": [{"task_id": "EXP-1", "source": "restored"}],
        }
        batch_import = {
            "status": "published_and_readback_verified",
            "batch_run_id": "BATCH-NO-AUTHORITY",
            "snapshot_id": "snapshot-no-authority",
        }
        with (
            patch(
                "scripts.storage.partitioned_runtime_lifecycle.activate_published_batch_snapshot",
                return_value={
                    "status": "active_runtime_verified",
                    "task_success_journaling_authorized": False,
                },
            ),
            patch.object(
                orchestrator, "record_batch_task_success",
            ) as record_success,
        ):
            with self.assertRaisesRegex(RuntimeError, "does not authorize"):
                orchestrator.activate_and_finalize_partitioned_task_batch(
                    self.db,
                    "BATCH-NO-AUTHORITY",
                    preparation,
                    batch_import,
                    repo="botsmanovavgmail/botseoru_engine",
                    active_database=self.db,
                    active_partition_dir=Path(self.temp.name) / "partitions",
                    runner=lambda *args, **kwargs: None,
                )
        record_success.assert_not_called()
