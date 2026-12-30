from __future__ import annotations

import csv
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from common.database import initialize_database
from scripts.importers.wordstat_importer import import_csv
from scripts.analyzers.semantic_expansion_audit import audit_database, cluster_for


class SemanticExpansionAuditTests(unittest.TestCase):
    def test_work_desk_variants_are_clustered_as_work_desks(self):
        relevant = {"relevance": "relevant", "segment": "content"}
        for query in (
            "рабочий стол",
            "лучших рабочих столов",
            "стол стоя",
            "стоячий стол",
            "стол с регулировкой высоты",
            "рабочий стол для мастерской",
            "стол для кабинета",
            "столы рабочие серые",
            "стол рабочий левый",
            "стоит стол рабочий",
            "рабочая поверхность стола",
        ):
            with self.subTest(query=query):
                self.assertEqual(cluster_for(query, relevant), "work_and_computer_desks")

    def test_audit_deduplicates_without_summing_impressions_and_exports_report(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            db = root / "registry.sqlite"
            source = root / "source.csv"
            output = root / "report"
            initialize_database(db)
            with source.open("w", encoding="utf-8-sig", newline="") as handle:
                writer = csv.writer(handle, delimiter=";")
                writer.writerow([
                    "Базовый запрос", "Поисковая фраза",
                    "Количество показов (в месяц)",
                ])
                writer.writerow(["мебель", "купить кухню", "120"])
                writer.writerow(["кухня", "купить кухню", "180"])
                writer.writerow(["стол", "обои на рабочий стол", "500"])
                writer.writerow(["мебель", "Много мебели", "75"])
            import_csv(source, db, run_id="WORDSTAT-EXP-AUDIT-1")

            result = audit_database(db, output)

            self.assertEqual(result["raw_observations"], 4)
            self.assertEqual(result["unique_queries"], 3)
            self.assertEqual(result["relevance"]["relevant"], 2)
            self.assertEqual(result["relevance"]["irrelevant"], 1)
            self.assertEqual(result["segments"]["brand"], 1)
            self.assertEqual(result["segments"]["content"], 2)
            report = (output / "semantic_expansion_audit.md").read_text(encoding="utf-8")
            self.assertIn("купить кухню", report)
            self.assertIn("## Segments", report)
            self.assertIn("- brand: **1**", report)
            self.assertTrue((output / "semantic_expansion_audit.csv").exists())
            self.assertTrue((output / "semantic_expansion_audit.json").exists())
            self.assertTrue((output / "semantic_expansion_manual_review.csv").exists())
            summary = json.loads((output / "semantic_expansion_audit.json").read_text(encoding="utf-8"))
            self.assertEqual(summary["segments"]["brand"], 1)
            self.assertEqual(summary["segments"]["content"], 2)
            self.assertEqual(summary["manual_review_count"], 0)
            with (output / "semantic_expansion_manual_review.csv").open(encoding="utf-8-sig") as review_file:
                self.assertIn("max_impressions", review_file.readline())


    def test_audit_does_not_create_or_initialize_a_missing_database(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            db = root / "missing.sqlite"
            output = root / "report"
            with self.assertRaises(sqlite3.OperationalError):
                audit_database(db, output)
            self.assertFalse(db.exists())


if __name__ == "__main__":
    unittest.main()
