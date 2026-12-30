from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from common.database import connect, initialize_database
from scripts.importers.wordstat_importer import import_csv, main


class SucceededWordstatImportRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.database = self.root / "registry.sqlite"
        self.source = self.root / "task.csv"
        initialize_database(self.database)
        with self.source.open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(
                handle,
                fieldnames=[
                    "Базовый запрос",
                    "Поисковая фраза",
                    "Количество показов (в месяц)",
                ],
                delimiter=";",
            )
            writer.writeheader()
            writer.writerow({
                "Базовый запрос": "металлическая дверь",
                "Поисковая фраза": "купить металлическую дверь",
                "Количество показов (в месяц)": "1250",
            })
        self.run_id = "WORDSTAT-RECOVERY-TEST"

    def tearDown(self):
        self.temp.cleanup()

    def test_exact_succeeded_retry_verifies_and_remains_idempotent(self):
        first = import_csv(self.source, self.database, "225", self.run_id)
        self.assertEqual(first[0], self.run_id)
        self.assertEqual(first[1], 1)
        second = import_csv(self.source, self.database, "225", self.run_id)
        self.assertEqual(second, (self.run_id, 0, 0))
        with connect(self.database) as db:
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM keyword_observations WHERE run_id=?",
                    (self.run_id,),
                ).fetchone()[0],
                1,
            )

    def test_legacy_cli_is_disabled(self):
        with self.assertRaisesRegex(SystemExit, "Direct Wordstat CSV import CLI is disabled"):
            main()

    def test_task_scoped_run_id_requires_durable_worker_authorization(self):
        with self.assertRaisesRegex(RuntimeError, "only be imported by the durable"):
            import_csv(self.source, self.database, "225", "WORDSTAT-TASK-" + "A" * 20)

    def test_task_scoped_run_id_is_allowed_for_durable_worker(self):
        run_id = "WORDSTAT-TASK-" + "A" * 20
        result = import_csv(
            self.source, self.database, "225", run_id, durable_task=True
        )
        self.assertEqual(result[0], run_id)
        self.assertEqual(result[1], 1)

    def test_failed_import_rolls_back_partial_observations(self):
        partial = self.root / "partial.csv"
        with partial.open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(
                handle,
                fieldnames=[
                    "Базовый запрос",
                    "Поисковая фраза",
                    "Количество показов (в месяц)",
                ],
                delimiter=";",
            )
            writer.writeheader()
            writer.writerow({
                "Базовый запрос": "металлическая дверь",
                "Поисковая фраза": "первая корректная фраза",
                "Количество показов (в месяц)": "1250",
            })
            writer.writerow({
                "Базовый запрос": "металлическая дверь",
                "Поисковая фраза": "ошибка вставки",
                "Количество показов (в месяц)": "999",
            })
        with connect(self.database) as db:
            db.execute(
                """
                CREATE TRIGGER reject_test_observation
                BEFORE INSERT ON keyword_observations
                WHEN NEW.impressions = 999
                BEGIN
                    SELECT RAISE(ABORT, 'synthetic observation insert failure');
                END
                """
            )

        with self.assertRaisesRegex(Exception, "synthetic observation insert failure"):
            import_csv(partial, self.database, "225", "WORDSTAT-PARTIAL-FAILURE")

        with connect(self.database) as db:
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM keyword_observations WHERE run_id=?",
                    ("WORDSTAT-PARTIAL-FAILURE",),
                ).fetchone()[0],
                0,
            )
            run = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id=?",
                ("WORDSTAT-PARTIAL-FAILURE",),
            ).fetchone()
            self.assertEqual(run["status"], "failed")

    def test_succeeded_run_with_missing_observation_fails_closed(self):
        import_csv(self.source, self.database, "225", self.run_id)
        with connect(self.database) as db:
            db.execute(
                "DELETE FROM keyword_observations WHERE run_id=?",
                (self.run_id,),
            )
        with self.assertRaisesRegex(RuntimeError, "do not exactly match"):
            import_csv(self.source, self.database, "225", self.run_id)

    def test_succeeded_run_with_conflicting_observation_fails_closed(self):
        import_csv(self.source, self.database, "225", self.run_id)
        with connect(self.database) as db:
            db.execute(
                "UPDATE keyword_observations SET impressions=9999 WHERE run_id=?",
                (self.run_id,),
            )
        with self.assertRaisesRegex(RuntimeError, "do not exactly match"):
            import_csv(self.source, self.database, "225", self.run_id)


if __name__ == "__main__":
    unittest.main()
