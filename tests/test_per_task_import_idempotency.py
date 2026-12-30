from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from scripts.importers.wordstat_importer import import_csv
from scripts.storage.task_recovery import task_collection_run_id


class PerTaskImporterIdempotencyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.db = self.root / "registry.sqlite"
        self.csv_path = self.root / "task.csv"
        with self.csv_path.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.writer(stream, delimiter=";")
            writer.writerow([
                "Базовый запрос",
                "Поисковая фраза",
                "Количество показов (в месяц)",
            ])
            writer.writerow(["металлический стол", "стол металлический лофт", "42"])

    def tearDown(self):
        self.temp.cleanup()

    def test_same_task_run_id_imports_once(self):
        run_id = task_collection_run_id("EXP-42")
        first = import_csv(self.csv_path, self.db, "225", run_id, durable_task=True)
        second = import_csv(self.csv_path, self.db, "225", run_id, durable_task=True)

        self.assertEqual(first, (run_id, 1, 0))
        self.assertEqual(second, (run_id, 0, 0))

        import sqlite3
        with sqlite3.connect(self.db) as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM keyword_observations WHERE run_id = ?",
                    (run_id,),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT status FROM pipeline_runs WHERE run_id = ?", (run_id,)
                ).fetchone()[0],
                "succeeded",
            )

    def test_explicit_empty_task_result_is_a_successful_idempotent_run(self):
        empty_csv = self.root / "empty-task.csv"
        with empty_csv.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.writer(stream, delimiter=";")
            writer.writerow([
                "Базовый запрос",
                "Поисковая фраза",
                "Количество показов (в месяц)",
            ])
        run_id = task_collection_run_id("EXP-EMPTY")
        first = import_csv(empty_csv, self.db, "225", run_id, allow_empty=True, durable_task=True)
        second = import_csv(empty_csv, self.db, "225", run_id, allow_empty=True, durable_task=True)
        self.assertEqual(first, (run_id, 0, 0))
        self.assertEqual(second, (run_id, 0, 0))

        import sqlite3
        with sqlite3.connect(self.db) as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT status FROM pipeline_runs WHERE run_id = ?", (run_id,)
                ).fetchone()[0],
                "succeeded",
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM keyword_observations WHERE run_id = ?",
                    (run_id,),
                ).fetchone()[0],
                0,
            )

    def test_empty_result_is_rejected_without_explicit_opt_in(self):
        empty_csv = self.root / "empty-default.csv"
        with empty_csv.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.writer(stream, delimiter=";")
            writer.writerow([
                "Базовый запрос",
                "Поисковая фраза",
                "Количество показов (в месяц)",
            ])
        with self.assertRaisesRegex(ValueError, "no valid Wordstat observations"):
            import_csv(empty_csv, self.db, "225", task_collection_run_id("EXP-EMPTY-DEFAULT"), durable_task=True)

    def test_different_tasks_get_distinct_pipeline_run_ids(self):
        self.assertNotEqual(
            task_collection_run_id("EXP-42"),
            task_collection_run_id("EXP-43"),
        )


if __name__ == "__main__":
    unittest.main()
