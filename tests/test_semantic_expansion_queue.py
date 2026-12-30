from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from scripts.importers.wordstat_importer import import_csv
from scripts.planners.semantic_expansion_queue import enqueue_candidates


class SemanticExpansionQueueSegmentationTests(unittest.TestCase):
    def test_service_and_equipment_segments_do_not_enter_furniture_queue(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "source.csv"
            database = root / "registry.sqlite"
            with source.open("w", encoding="utf-8-sig", newline="") as handle:
                writer = csv.writer(handle, delimiter=";")
                writer.writerow([
                    "Базовый запрос", "Поисковая фраза",
                    "Количество показов (в месяц)",
                ])
                writer.writerow(["мебель", "купить кухню", "120"])
                writer.writerow(["мебель", "чистка мягкой мебели", "90"])
                writer.writerow(["стол", "теннисный стол купить", "80"])
                writer.writerow(["стол", "обои на рабочий стол", "100"])
            import_csv(source, database, run_id="WORDSTAT-QUEUE-SEGMENTS-1")

            result = enqueue_candidates(
                db_path=database,
                min_impressions=0,
                max_tasks=30,
                source_run_id="WORDSTAT-QUEUE-SEGMENTS-1",
            )

            self.assertEqual(result["candidate_rows"], 1)
            self.assertEqual(result["services"], 1)
            self.assertEqual(result["equipment"], 1)
            self.assertEqual(result["irrelevant"], 1)
            self.assertEqual([item["phrase"] for item in result["preview"]], ["купить кухню"])
            self.assertEqual([item["phrase"] for item in result["service_preview"]], ["чистка мягкой мебели"])
            self.assertEqual([item["phrase"] for item in result["equipment_preview"]], ["теннисный стол купить"])
            self.assertEqual(result["new_tasks"], 1)


if __name__ == "__main__":
    unittest.main()
