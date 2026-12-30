from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.analyzers.semantic_analyzer import (
    CATEGORIES,
    extract_json_array,
    load_target_keywords,
    normalize_query,
    validate_results,
)
from common.database import initialize_database, connect


class SemanticAnalyzerTests(unittest.TestCase):
    def test_normalize_query_collapses_whitespace_and_case(self):
        self.assertEqual(normalize_query("  SEO   аудит  "), "seo аудит")

    def test_extract_json_array_accepts_plain_and_fenced_json(self):
        expected = [{"query": "что такое SEO", "category": "Инфо SEO", "reason": "info"}]
        self.assertEqual(extract_json_array(json.dumps(expected, ensure_ascii=False)), expected)
        fenced = "```json\n" + json.dumps(expected, ensure_ascii=False) + "\n```"
        self.assertEqual(extract_json_array(fenced), expected)

    def test_validation_rejects_missing_unknown_duplicate_and_invalid_category(self):
        batch = [
            {"keyword_id": "KW1", "normalized_query": "seo аудит", "display_query": "SEO аудит"},
            {"keyword_id": "KW2", "normalized_query": "создать сайт", "display_query": "создать сайт"},
        ]
        valid = [
            {"query": "SEO аудит", "category": "Заказать", "reason": "service"},
            {"query": "создать сайт", "category": "Инфо Сайт", "reason": "how-to"},
        ]
        self.assertEqual(len(validate_results(valid, batch)), 2)

        with self.assertRaisesRegex(ValueError, "пропустила"):
            validate_results(valid[:1], batch)
        with self.assertRaisesRegex(ValueError, "неизвестный"):
            validate_results(valid + [{"query": "чужой запрос", "category": "Цена"}], batch)
        with self.assertRaisesRegex(ValueError, "повторила"):
            validate_results(valid + [valid[0]], batch)
        bad_category = [dict(valid[0], category="Неизвестно"), valid[1]]
        with self.assertRaisesRegex(ValueError, "Недопустимая категория"):
            validate_results(bad_category, batch)

    def test_load_target_keywords_deduplicates_phrase_and_uses_max_impressions(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "test.db"
            initialize_database(db_path)
            with connect(db_path) as connection:
                connection.execute(
                    """INSERT INTO pipeline_runs(run_id, stage, status, started_at, config_json)
                       VALUES ('WORDSTAT-1', 'wordstat_collection', 'succeeded',
                               '2026-01-01T00:00:00Z', '{}')"""
                )
                connection.execute(
                    """INSERT INTO keywords(keyword_id, normalized_query, display_query,
                                              first_seen_at, created_at)
                       VALUES ('KW1', 'seo аудит', 'SEO аудит', '2026-01-01', '2026-01-01')"""
                )
                connection.execute(
                    """INSERT INTO keyword_observations(
                           observation_id, keyword_id, run_id, base_phrase, region_id,
                           impressions, collected_at)
                       VALUES
                           ('OBS1', 'KW1', 'WORDSTAT-1', 'SEO', '225', 120, '2026-01-01'),
                           ('OBS2', 'KW1', 'WORDSTAT-1', 'СЕО', '225', 150, '2026-01-01')"""
                )
                source_id, rows = load_target_keywords(connection, None, 300)

            self.assertEqual(source_id, "WORDSTAT-1")
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["keyword_id"], "KW1")
            self.assertEqual(rows[0]["impressions"], 150)


if __name__ == "__main__":
    unittest.main(verbosity=2)
