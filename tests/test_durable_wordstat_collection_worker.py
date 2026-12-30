from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from common.database import connect
from scripts.collectors.durable_wordstat_collection_worker import process_wordstat_collection
from scripts.storage.task_errors import TaskInfrastructureError
from scripts.storage.task_recovery import task_collection_run_id
from scripts.storage.task_result_store import mark_v2_task_attempt_started
from scripts.storage.task_release_namespace import v2_intent_run_id
from tests.test_github_release_store import FakeGh

CSV = (
    "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n"
    "metal desk;metal desk base;42\n"
)
EMPTY_CSV = "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n"


class DurableWordstatCollectionWorkerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.db = self.root / "registry.sqlite"
        self.gh = FakeGh()
        self.calls = []
        from common.database import initialize_database
        initialize_database(self.db)

    def tearDown(self):
        self.temp.cleanup()

    def collector(self, topics, region, limit, destination, db_path, before_request=None, on_request_reserved=None):
        if before_request:
            before_request()
        if on_request_reserved:
            on_request_reserved("req-WORDSTAT-RUN-1", 1700000001.0)
        self.calls.append(("collect", topics, region, limit))
        Path(destination).write_text(CSV, encoding="utf-8")

    def importer(self, path, db_path, region, run_id, allow_empty=False, durable_task=False):
        self.calls.append(("import", run_id, allow_empty, durable_task))
        with connect(db_path) as db:
            db.execute(
                "INSERT OR IGNORE INTO pipeline_runs(run_id,stage,status,started_at,finished_at,config_json) "
                "VALUES (?,'wordstat_collection','succeeded','2026-01-01T00:00:00Z',"
                "'2026-01-01T00:00:01Z','{}')",
                (run_id,),
            )

    def run_worker(self, collector=None, importer=None, task_id="WORDSTAT-RUN-1"):
        return process_wordstat_collection(
            topics=["metal desk", "metal table"],
            region_id="225",
            phrases_per_topic=2000,
            db_path=self.db,
            repo="owner/repo",
            task_id=task_id,
            output_dir=self.root / "out",
            collector=collector or self.collector,
            importer=importer or self.importer,
            runner=self.gh,
        )

    def test_collection_persists_intent_and_result_before_import(self):
        result = self.run_worker()
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["source"], "collected_and_staged")
        self.assertEqual(result["run_id"], task_collection_run_id("WORDSTAT-RUN-1"))
        self.assertIn("wordstat-" + v2_intent_run_id("WORDSTAT-RUN-1"), self.gh.releases)
        self.assertIn("wordstat-TASK-V2-RESULT-" + __import__("hashlib").sha256(b"WORDSTAT-RUN-1").hexdigest(), self.gh.releases)
        self.assertEqual(self.calls[0][0], "collect")
        self.assertEqual(self.calls[1], ("import", result["run_id"], True, True))

    def test_rerun_restores_without_calling_wordstat_again(self):
        first = self.run_worker()
        self.calls.clear()
        with connect(self.db) as db:
            db.execute("DELETE FROM api_request_log")
        second = self.run_worker()
        self.assertEqual(first["source"], "collected_and_staged")
        self.assertEqual(second["source"], "restored")
        self.assertEqual(second["run_id"], first["run_id"])
        self.assertFalse(any(call[0] == "collect" for call in self.calls))
        self.assertEqual(self.calls, [("import", first["run_id"], True, True)])
        with connect(self.db) as db:
            restored = db.execute(
                "SELECT request_id,service,requested_at FROM api_request_log"
            ).fetchall()
        self.assertEqual(
            [tuple(row) for row in restored],
            [("req-WORDSTAT-RUN-1", "yandex_wordstat", 1700000001.0)],
        )

    def test_intent_without_result_stops_without_recollecting(self):
        mark_v2_task_attempt_started(
            "owner/repo", "WORDSTAT-RUN-1", self.gh,
            provenance={
                "region_id": "225",
                "collected_at": "2026-12-30T12:00:00+00:00",
                "source_file": "wordstat-task-WORDSTAT-RUN-1.csv",
            },
        )
        with self.assertRaises(TaskInfrastructureError):
            self.run_worker()
        self.assertEqual(self.calls, [])

    def test_empty_wordstat_result_is_imported_as_success(self):
        def empty_collector(topics, region, limit, destination, db_path, before_request=None, on_request_reserved=None):
            if before_request:
                before_request()
            if on_request_reserved:
                on_request_reserved("req-WORDSTAT-EMPTY", 1700000002.0)
            Path(destination).write_text(EMPTY_CSV, encoding="utf-8")
        result = self.run_worker(collector=empty_collector, task_id="WORDSTAT-EMPTY")
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["source"], "collected_and_staged")
        self.assertEqual(self.calls, [("import", result["run_id"], True, True)])

    def test_preflight_failure_before_request_does_not_create_intent(self):
        def preflight_failure(*args, before_request=None, on_request_reserved=None):
            raise RuntimeError("safety budget reached before HTTP request")
        with self.assertRaises(TaskInfrastructureError):
            self.run_worker(collector=preflight_failure, task_id="WORDSTAT-PREFLIGHT")
        self.assertNotIn("wordstat-" + v2_intent_run_id("WORDSTAT-PREFLIGHT"), self.gh.releases)


    def test_partitioned_import_mode_publishes_partition_instead_of_legacy_importer(self):
        from unittest.mock import patch

        expected = {"status": "succeeded", "run_id": task_collection_run_id("WORDSTAT-PARTITIONED")}
        with patch(
            "scripts.importers.partitioned_wordstat_backend.publish_partitioned_csv",
            return_value=expected,
        ) as publish:
            result = process_wordstat_collection(
                topics=["metal desk"], region_id="225", phrases_per_topic=2000,
                db_path=self.db, repo="owner/repo", task_id="WORDSTAT-PARTITIONED",
                output_dir=self.root / "partitioned-out", collector=self.collector,
                importer=self.importer, runner=self.gh, partitioned_import=True,
            )
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(self.calls[0][0], "collect")
        self.assertFalse(any(call[0] == "import" for call in self.calls))
        args = publish.call_args
        self.assertEqual(args.args[1:5], (
            task_collection_run_id("WORDSTAT-PARTITIONED"), self.db, "225", "owner/repo",
        ))
        self.assertEqual(args.args[5], self.root / "partitioned-out" / "partitions")
        self.assertEqual(args.args[6], self.root / "partitioned-out" / "partition-remote-verify")


if __name__ == "__main__":
    unittest.main()