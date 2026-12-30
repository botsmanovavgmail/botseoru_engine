from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from common.database import connect, initialize_database
from scripts.analyzers import semantic_analyzer


class SemanticAnalyzerIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.db_path = Path(self.temp_dir.name) / "integration.db"
        initialize_database(self.db_path)
        with connect(self.db_path) as connection:
            connection.execute(
                """INSERT INTO pipeline_runs(
                       run_id, stage, status, started_at, config_json
                   ) VALUES ('WORDSTAT-INT', 'wordstat_collection', 'succeeded',
                             '2026-01-01T00:00:00Z', '{}')"""
            )
            for index, (query, impressions) in enumerate(
                [("SEO аудит", 300), ("создать сайт", 200), ("цена SEO", 100)], start=1
            ):
                keyword_id = f"KW{index}"
                connection.execute(
                    """INSERT INTO keywords(
                           keyword_id, normalized_query, display_query,
                           first_seen_at, created_at
                       ) VALUES (?, ?, ?, '2026-01-01', '2026-01-01')""",
                    (keyword_id, query.casefold(), query),
                )
                connection.execute(
                    """INSERT INTO keyword_observations(
                           observation_id, keyword_id, run_id, base_phrase,
                           region_id, impressions, collected_at
                       ) VALUES (?, ?, 'WORDSTAT-INT', 'SEO', '225', ?,
                                 '2026-01-01')""",
                    (f"OBS{index}", keyword_id, impressions),
                )

    @staticmethod
    def fake_batch(_session, batch, _api_key, _folder_id, _retries):
        return [
            {
                "keyword_id": row["keyword_id"],
                "query": row["display_query"],
                "category": "Инфо SEO",
                "reason": "mocked integration response",
            }
            for row in batch
        ]

    def run_with_mocks(self, *, batch_size, analyze_side_effect, source_run_id="WORDSTAT-INT"):
        with (
            patch.object(semantic_analyzer, "get_yandex_credentials",
                         return_value=("fake-api-key", "fake-folder")),
            patch.object(semantic_analyzer, "analyze_batch",
                         side_effect=analyze_side_effect),
        ):
            return semantic_analyzer.run_analysis(
                self.db_path, source_run_id, top_n=10,
                batch_size=batch_size, retries=1,
            )

    def test_complete_cycle_persists_results_and_marks_run_succeeded(self):
        run_id, succeeded, failed = self.run_with_mocks(
            batch_size=2, analyze_side_effect=self.fake_batch
        )

        self.assertEqual((succeeded, failed), (3, 0))
        with connect(self.db_path) as connection:
            run = connection.execute(
                "SELECT status, finished_at, error_summary FROM pipeline_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            analyses = connection.execute(
                "SELECT keyword_id, category, intent, reason FROM keyword_analyses WHERE run_id = ?",
                (run_id,),
            ).fetchall()
            events = connection.execute(
                "SELECT event_type, details_json FROM pipeline_events WHERE run_id = ?",
                (run_id,),
            ).fetchall()

        self.assertEqual(run["status"], "succeeded")
        self.assertIsNotNone(run["finished_at"])
        self.assertIsNone(run["error_summary"])
        self.assertEqual(len(analyses), 3)
        self.assertEqual({row["keyword_id"] for row in analyses}, {"KW1", "KW2", "KW3"})
        self.assertTrue(all(row["category"] == "Инфо SEO" for row in analyses))
        self.assertTrue(all(row["intent"] == "Инфо SEO" for row in analyses))
        event_types = [row["event_type"] for row in events]
        self.assertEqual(event_types.count("batch_succeeded"), 2)
        self.assertEqual(event_types[-1], "analysis_finished")
        final_details = json.loads(events[-1]["details_json"])
        self.assertEqual(final_details, {
            "status": "succeeded", "succeeded": 3, "failed": 0
        })

    def test_failed_batch_keeps_successful_batches_and_marks_run_partial(self):
        def succeed_except_middle(session, batch, api_key, folder_id, retries):
            if batch[0]["keyword_id"] == "KW2":
                raise RuntimeError("simulated model/API failure")
            return self.fake_batch(session, batch, api_key, folder_id, retries)

        run_id, succeeded, failed = self.run_with_mocks(
            batch_size=1, analyze_side_effect=succeed_except_middle
        )

        self.assertEqual((succeeded, failed), (2, 1))
        with connect(self.db_path) as connection:
            run = connection.execute(
                "SELECT status, error_summary FROM pipeline_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            saved_ids = {
                row["keyword_id"] for row in connection.execute(
                    "SELECT keyword_id FROM keyword_analyses WHERE run_id = ?",
                    (run_id,),
                ).fetchall()
            }
            failed_event = connection.execute(
                """SELECT details_json FROM pipeline_events
                   WHERE run_id = ? AND event_type = 'batch_failed'""",
                (run_id,),
            ).fetchone()
            finished_event = connection.execute(
                """SELECT details_json FROM pipeline_events
                   WHERE run_id = ? AND event_type = 'analysis_finished'""",
                (run_id,),
            ).fetchone()

        self.assertEqual(run["status"], "partial")
        self.assertIn("1", run["error_summary"])
        self.assertEqual(saved_ids, {"KW1", "KW3"})
        self.assertIsNotNone(failed_event)
        self.assertEqual(json.loads(failed_event["details_json"])["batch_number"], 2)
        self.assertEqual(json.loads(finished_event["details_json"]), {
            "status": "partial", "succeeded": 2, "failed": 1
        })

    def test_critical_setup_error_marks_run_failed_and_is_reraised(self):
        with self.assertRaisesRegex(RuntimeError, "не найдено поисковых фраз"):
            self.run_with_mocks(
                batch_size=1,
                analyze_side_effect=self.fake_batch,
                source_run_id="MISSING-SOURCE",
            )

        with connect(self.db_path) as connection:
            run = connection.execute(
                """SELECT run_id, status, finished_at, error_summary
                   FROM pipeline_runs WHERE stage = 'semantic_analysis'
                   ORDER BY started_at DESC LIMIT 1"""
            ).fetchone()
            failure_event = connection.execute(
                """SELECT details_json FROM pipeline_events
                   WHERE run_id = ? AND event_type = 'analysis_failed'""",
                (run["run_id"],),
            ).fetchone()

        self.assertEqual(run["status"], "failed")
        self.assertIsNotNone(run["finished_at"])
        self.assertIn("не найдено поисковых фраз", run["error_summary"])
        self.assertIsNotNone(failure_event)


if __name__ == "__main__":
    unittest.main(verbosity=2)
