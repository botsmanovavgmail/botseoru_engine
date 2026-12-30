from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.storage.task_errors import TaskInfrastructureError
from scripts.storage.task_recovery import task_collection_run_id
from scripts.storage.wordstat_task_adapters import build_wordstat_task_callbacks


class WordstatTaskAdapterTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.db = self.root / "registry.sqlite"
        self.out = self.root / "out"
        self.out.mkdir()
        self.calls = []

    def tearDown(self):
        self.temp.cleanup()

    def test_preflight_restores_every_task_event_before_processing(self):
        events = {
            "EXP-1": [{"request_id": "req-1", "service": "yandex_wordstat", "requested_at": 1700000001.0}],
            "EXP-2": [{"request_id": "req-2", "service": "yandex_wordstat", "requested_at": 1700000002.0}],
        }
        restored = []
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=100, output_dir=self.out,
        )
        tasks = [
            {"task_id": "EXP-1", "display_query": "one"},
            {"task_id": "EXP-2", "display_query": "two"},
        ]
        callbacks["bind_tasks"](tasks)
        def restore_events(repo, task_id, runner=None):
            restored.append(task_id)
            return events[task_id]
        with patch("scripts.storage.wordstat_task_adapters.restore_task_request_events", side_effect=restore_events):
            with patch("scripts.storage.wordstat_task_adapters.restore_api_request_events", return_value=2) as restore_db:
                self.assertEqual(callbacks["preflight_restore"](tasks), 2)
        self.assertEqual(restored, ["EXP-1", "EXP-2"])
        self.assertEqual(restore_db.call_args.args[0], events["EXP-1"] + events["EXP-2"])
        self.assertEqual(restore_db.call_args.args[1], self.db)

    def test_preflight_failure_is_infrastructure_error(self):
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=100, output_dir=self.out,
        )
        tasks = [{"task_id": "EXP-1", "display_query": "one"}]
        callbacks["bind_tasks"](tasks)
        with patch("scripts.storage.wordstat_task_adapters.restore_task_request_events", side_effect=OSError("release unavailable")):
            with self.assertRaises(TaskInfrastructureError):
                callbacks["preflight_restore"](tasks)
    def test_collector_adapter_preserves_shared_db_and_single_task(self):
        def collector(topics, region, limit, destination, db_path, before_request=None, on_request_reserved=None):
            if before_request:
                before_request()
            if on_request_reserved:
                on_request_reserved("req-1", 1700000001.0)
            self.calls.append((topics, region, limit, Path(db_path)))
            Path(destination).write_text(
                "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n"
                "desk;desk metal;12\n", encoding="utf-8"
            )
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=2000, output_dir=self.out, collector=collector,
            mark_attempt_started=lambda task_id: self.calls.append(("started", task_id)),
            record_request_event=lambda request_id, requested_at: self.calls.append(("request", request_id, requested_at)),
        )
        callbacks["bind_tasks"]([{"task_id":"EXP-1","display_query":"metal desk"}])
        target = callbacks["collect_result"]("EXP-1", self.out / "EXP-1" / "result.csv")
        self.assertTrue(target.is_file())
        self.assertEqual(self.calls, [
            ("started", "EXP-1"),
            ("request", "req-1", 1700000001.0),
            (["metal desk"], "225", 2000, self.db),
        ])

    def test_collector_error_is_fail_closed(self):
        def collector(*args, before_request=None, on_request_reserved=None):
            if before_request:
                before_request()
            if on_request_reserved:
                on_request_reserved("req-1", 1700000001.0)
            raise RuntimeError("network unavailable")
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=100, output_dir=self.out, collector=collector,
            mark_attempt_started=lambda task_id: None,
            record_request_event=lambda request_id, requested_at: None,
        )
        callbacks["bind_tasks"]([{"task_id":"EXP-1","display_query":"metal desk"}])
        with self.assertRaises(TaskInfrastructureError):
            callbacks["collect_result"]("EXP-1", self.out / "EXP-1.csv")


    def test_intent_marker_failure_prevents_paid_collector_call(self):
        def collector(*args, before_request=None, on_request_reserved=None):
            if before_request:
                before_request()
            if on_request_reserved:
                on_request_reserved("req-1", 1700000001.0)
            self.calls.append("collector")
        def fail_marker(task_id):
            raise OSError("intent release unavailable")
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=100, output_dir=self.out, collector=collector,
            mark_attempt_started=fail_marker,
        )
        callbacks["bind_tasks"]([{"task_id":"EXP-1","display_query":"metal desk"}])
        with self.assertRaises(TaskInfrastructureError):
            callbacks["collect_result"]("EXP-1", self.out / "EXP-1.csv")
        self.assertEqual(self.calls, [])


    def test_preflight_failure_does_not_create_paid_attempt_marker(self):
        def collector(*args, before_request=None, on_request_reserved=None):
            raise RuntimeError("safety budget reached before request reservation")
        markers = []
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=100, output_dir=self.out, collector=collector,
            mark_attempt_started=lambda task_id: markers.append(task_id),
        )
        callbacks["bind_tasks"]([{"task_id":"EXP-1","display_query":"metal desk"}])
        with self.assertRaises(TaskInfrastructureError):
            callbacks["collect_result"]("EXP-1", self.out / "EXP-1.csv")
        self.assertEqual(markers, [])

    def test_retries_reuse_one_task_intent_marker(self):
        markers = []
        requests = []
        def collector(*args, before_request=None, on_request_reserved=None):
            before_request()
            on_request_reserved("req-1", 1700000001.0)
            before_request()
            on_request_reserved("req-2", 1700000002.0)
            Path(args[3]).write_text(
                "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\\n"
                "desk;desk metal;12\\n", encoding="utf-8"
            )
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=100, output_dir=self.out, collector=collector,
            mark_attempt_started=lambda task_id: markers.append(task_id),
            record_request_event=lambda request_id, requested_at: requests.append((request_id, requested_at)),
        )
        callbacks["bind_tasks"]([{"task_id":"EXP-1","display_query":"metal desk"}])
        callbacks["collect_result"]("EXP-1", self.out / "EXP-1.csv")
        self.assertEqual(markers, ["EXP-1"])
        self.assertEqual(requests, [("req-1", 1700000001.0), ("req-2", 1700000002.0)])

    def test_import_adapter_uses_stable_child_run_id(self):
        source = self.out / "EXP-1.csv"
        source.write_text("data", encoding="utf-8")
        imported = []
        def importer(path, db_path, region, run_id, allow_empty=False, durable_task=False):
            imported.append((path, Path(db_path), region, run_id, allow_empty, durable_task))
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=100, output_dir=self.out, importer=importer,
        )
        callbacks["bind_tasks"]([{"task_id":"EXP-1","display_query":"metal desk"}])
        run_id = task_collection_run_id("EXP-1")
        callbacks["import_result"](run_id, source)
        self.assertEqual(imported, [(source, self.db, "225", run_id, True, True)])

    def test_unknown_run_id_is_not_imported(self):
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=100, output_dir=self.out,
        )
        callbacks["bind_tasks"]([{"task_id":"EXP-1","display_query":"metal desk"}])
        with self.assertRaises(TaskInfrastructureError):
            callbacks["import_result"]("WORDSTAT-TASK-UNKNOWN", self.out / "x.csv")

    def test_duplicate_task_binding_rejected(self):
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=100, output_dir=self.out,
        )
        with self.assertRaises(ValueError):
            callbacks["bind_tasks"]([
                {"task_id":"EXP-1","display_query":"one"},
                {"task_id":"EXP-1","display_query":"two"},
            ])


    def test_partitioned_import_adapter_uses_stable_run_id_and_configured_paths(self):
        source = self.out / "EXP-1.csv"
        source.write_text("csv", encoding="utf-8")
        partition_dir = self.out / "partitions"
        verify_dir = self.out / "verify"
        callbacks = build_wordstat_task_callbacks(
            repo="owner/repo", db_path=self.db, region_id="225",
            phrases_per_topic=100, output_dir=self.out,
            partitioned_import=True, partition_dir=partition_dir,
            remote_verify_dir=verify_dir,
        )
        callbacks["bind_tasks"]([{"task_id": "EXP-1", "display_query": "metal desk"}])
        run_id = task_collection_run_id("EXP-1")
        expected = {"status": "succeeded", "run_id": run_id}
        with patch(
            "scripts.importers.partitioned_wordstat_backend.publish_partitioned_csv",
            return_value=expected,
        ) as publish:
            result = callbacks["import_result"](run_id, source)
        self.assertEqual(result, expected)
        args = publish.call_args
        self.assertEqual(args.args, (source, run_id, self.db, "225", "owner/repo",
                                     partition_dir, verify_dir))
        self.assertTrue(callable(args.kwargs["runner"]))

    def test_partitioned_import_requires_storage_paths(self):
        with self.assertRaisesRegex(ValueError, "requires partition_dir"):
            build_wordstat_task_callbacks(
                repo="owner/repo", db_path=self.db, region_id="225",
                phrases_per_topic=100, output_dir=self.out,
                partitioned_import=True,
            )


if __name__ == "__main__":
    unittest.main()