from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from scripts.storage.task_errors import TaskInfrastructureError
from scripts.storage.task_recovery import recover_or_collect_task, task_collection_run_id

CSV = (
    "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n"
    "metal table;metal table base;42\n"
)


class FakeDurableStore:
    def __init__(self):
        self.payloads = {}
        self.stage_calls = 0
        self.restore_calls = 0

    def restore(self, task_id, destination):
        self.restore_calls += 1
        payload = self.payloads.get(task_id)
        if payload is None:
            return None
        destination.mkdir(parents=True, exist_ok=True)
        path = destination / f"{task_id}.csv"
        path.write_bytes(payload)
        return path

    def stage(self, task_id, source):
        self.stage_calls += 1
        self.payloads.setdefault(task_id, source.read_bytes())
        if self.payloads[task_id] != source.read_bytes():
            raise RuntimeError("immutable task result differs")
        return {"sha256": "test"}


class TaskRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.store = FakeDurableStore()
        self.collect_calls = 0
        self.imported = set()
        self.marked = set()

    def tearDown(self):
        self.temp.cleanup()

    def collect(self, task_id, destination):
        self.collect_calls += 1
        destination.write_text(CSV, encoding="utf-8")
        return destination

    def import_idempotently(self, run_id, path):
        # Models the importer's stable-run-id succeeded/no-op behavior.
        self.assertTrue(path.is_file())
        self.imported.add(run_id)

    def mark(self, task_id):
        self.marked.add(task_id)

    def execute(self, **overrides):
        args = dict(
            task_id="EXP-42",
            output_dir=self.root,
            restore_result=self.store.restore,
            collect_result=self.collect,
            stage_result=self.store.stage,
            import_result=self.import_idempotently,
            mark_collected=self.mark,
        )
        args.update(overrides)
        return recover_or_collect_task(**args)

    def test_first_attempt_stages_before_import_and_mark(self):
        events = []
        def stage(task_id, path):
            events.append("stage")
            self.store.stage(task_id, path)
        def importer(run_id, path):
            events.append("import")
            self.import_idempotently(run_id, path)
        def mark(task_id):
            events.append("mark")
            self.marked.add(task_id)

        result = self.execute(stage_result=stage, import_result=importer, mark_collected=mark)
        self.assertEqual(result["source"], "collected_and_staged")
        self.assertEqual(events, ["stage", "import", "mark"])
        self.assertEqual(self.collect_calls, 1)

    def test_crash_after_durable_stage_recovers_without_second_collection(self):
        def fail_import(run_id, path):
            raise RuntimeError("simulated crash after durable stage")
        with self.assertRaisesRegex(RuntimeError, "simulated crash"):
            self.execute(import_result=fail_import)
        self.assertIn("EXP-42", self.store.payloads)
        self.assertEqual(self.marked, set())

        result = self.execute()
        self.assertEqual(result["source"], "restored")
        self.assertEqual(self.collect_calls, 1)
        self.assertEqual(self.store.stage_calls, 1)
        self.assertIn("EXP-42", self.marked)

    def test_crash_after_import_before_mark_retries_idempotent_import(self):
        attempts = {"mark": 0}
        def fail_first_mark(task_id):
            attempts["mark"] += 1
            if attempts["mark"] == 1:
                raise RuntimeError("simulated crash before task status commit")
            self.marked.add(task_id)

        with self.assertRaisesRegex(RuntimeError, "simulated crash"):
            self.execute(mark_collected=fail_first_mark)
        self.assertEqual(len(self.imported), 1)

        result = self.execute(mark_collected=fail_first_mark)
        self.assertEqual(result["source"], "restored")
        self.assertEqual(self.collect_calls, 1)
        self.assertEqual(len(self.imported), 1)
        self.assertIn("EXP-42", self.marked)

    def test_stage_failure_never_imports_or_marks(self):
        def fail_stage(task_id, path):
            raise RuntimeError("simulated durable store outage")
        with self.assertRaisesRegex(RuntimeError, "durable store outage"):
            self.execute(stage_result=fail_stage)
        self.assertEqual(self.imported, set())
        self.assertEqual(self.marked, set())

    def test_empty_collector_output_fails_closed(self):
        def empty(task_id, destination):
            destination.write_bytes(b"")
            return destination
        with self.assertRaisesRegex(RuntimeError, "non-empty"):
            self.execute(collect_result=empty)
        self.assertEqual(self.store.stage_calls, 0)
        self.assertEqual(self.imported, set())

    def test_header_only_collector_output_is_staged_as_zero_result(self):
        def header_only(task_id, destination):
            destination.write_text(
                "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n",
                encoding="utf-8",
            )
            return destination
        result = self.execute(collect_result=header_only)
        self.assertEqual(result["source"], "collected_and_staged")
        self.assertEqual(self.store.stage_calls, 1)
        self.assertEqual(len(self.imported), 1)
        self.assertIn("EXP-42", self.marked)

    def test_malformed_restored_result_is_not_imported(self):
        self.store.payloads["EXP-42"] = (
            "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n"
            "metal table;;not-a-count\n"
        ).encode()
        with self.assertRaisesRegex(TaskInfrastructureError, "incomplete observation"):
            self.execute()
        self.assertEqual(self.collect_calls, 0)
        self.assertEqual(self.imported, set())

    def test_unsafe_task_id_is_rejected(self):
        with self.assertRaises(ValueError):
            self.execute(task_id="../EXP-42")

    def test_task_run_id_is_stable(self):
        self.assertEqual(task_collection_run_id("EXP-42"), task_collection_run_id("EXP-42"))
        self.assertNotEqual(task_collection_run_id("EXP-42"), task_collection_run_id("EXP-43"))


if __name__ == "__main__":
    unittest.main()
