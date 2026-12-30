from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from scripts.storage.partitioned_wordstat import (
    connect_partitioned_observations,
    export_run_partition,
)


class PartitionedWordstatQueryParityTests(unittest.TestCase):
    """Prove production consumer SQL sees the same rows via legacy and partition readers."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.registry = self.root / "registry.sqlite"
        self.partitions = self.root / "partitions"
        db = sqlite3.connect(self.registry)
        db.executescript(
            """
            CREATE TABLE keywords (
                keyword_id TEXT PRIMARY KEY,
                normalized_query TEXT NOT NULL,
                display_query TEXT NOT NULL
            );
            CREATE TABLE pipeline_runs (
                run_id TEXT PRIMARY KEY,
                stage TEXT NOT NULL,
                status TEXT NOT NULL,
                started_at TEXT,
                finished_at TEXT,
                config_json TEXT
            );
            CREATE TABLE semantic_expansion_tasks (
                task_id TEXT PRIMARY KEY,
                keyword_id TEXT NOT NULL,
                region_id TEXT NOT NULL,
                depth INTEGER NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                max_impressions INTEGER,
                source_collection_run_id TEXT,
                priority INTEGER NOT NULL DEFAULT 0,
                root_keyword_id TEXT
            );
            CREATE TABLE keyword_observations (
                observation_id TEXT PRIMARY KEY,
                keyword_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                base_phrase TEXT NOT NULL,
                region_id TEXT NOT NULL,
                impressions INTEGER NOT NULL,
                collected_at TEXT NOT NULL,
                source_file TEXT,
                source_row INTEGER
            );
            """
        )
        db.executemany(
            "INSERT INTO keywords VALUES (?, ?, ?)",
            [
                ("kw-table", "рабочий стол", "Рабочий стол"),
                ("kw-desk", "стол письменный", "Стол письменный"),
                ("kw-kitchen", "кухня металлическая", "Кухня металлическая"),
            ],
        )
        db.executemany(
            "INSERT INTO pipeline_runs VALUES (?, ?, ?, ?, ?, ?)",
            [
                ("run-parent", "wordstat_collection", "succeeded",
                 "2026-12-17T10:00:00Z", "2026-12-17T10:10:00Z", "{}"),
                ("WORDSTAT-EXP-child", "wordstat_collection", "succeeded",
                 "2026-12-18T10:00:00Z", "2026-12-18T10:10:00Z",
                 '{"source":"semantic_expansion_queue"}'),
            ],
        )
        db.executemany(
            "INSERT INTO semantic_expansion_tasks "
            "(task_id, keyword_id, region_id, depth, status, attempts, max_impressions, "
            "source_collection_run_id, priority, root_keyword_id) "
            "VALUES (?, ?, '225', ?, ?, 1, ?, ?, ?, ?)",
            [
                ("task-parent", "kw-table", 1, "collected", 100, "run-parent", 100, "kw-table"),
            ],
        )
        observations = [
            ("obs-1", "kw-desk", "WORDSTAT-EXP-child", "рабочий стол", "225", 120,
             "2026-12-18T10:01:00Z", "child.csv", 2),
            ("obs-2", "kw-desk", "WORDSTAT-EXP-child", "стол письменный", "225", 80,
             "2026-12-18T10:02:00Z", "child.csv", 3),
            ("obs-3", "kw-kitchen", "run-parent", "кухня", "225", 45,
             "2026-12-17T10:01:00Z", "parent.csv", 2),
            ("obs-4", "kw-table", "WORDSTAT-EXP-child", "рабочий стол", "213", 999,
             "2026-12-18T10:03:00Z", "child.csv", 4),
        ]
        db.executemany("INSERT INTO keyword_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", observations)
        db.commit()
        db.close()

        export_run_partition(self.registry, self.partitions, "run-parent")
        export_run_partition(self.registry, self.partitions, "WORDSTAT-EXP-child")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def _rows(self, connection: sqlite3.Connection, sql: str, params=()):
        return [tuple(row) for row in connection.execute(sql, params).fetchall()]

    def _assert_query_parity(self, sql: str, params=()) -> None:
        legacy = sqlite3.connect(f"file:{self.registry.resolve().as_posix()}?mode=ro", uri=True)
        legacy.row_factory = sqlite3.Row
        try:
            expected = self._rows(legacy, sql, params)
        finally:
            legacy.close()

        with connect_partitioned_observations(
            self.partitions, registry_db=self.registry
        ) as partitioned:
            actual = self._rows(partitioned, sql, params)
        self.assertEqual(actual, expected)

    def test_semantic_analyzer_grouping_and_max_impressions(self) -> None:
        self._assert_query_parity(
            """
            SELECT k.keyword_id, k.normalized_query, k.display_query,
                   MAX(o.impressions) AS impressions
            FROM keyword_observations AS o
            JOIN keywords AS k ON k.keyword_id = o.keyword_id
            WHERE o.run_id = ?
            GROUP BY k.keyword_id, k.normalized_query, k.display_query
            ORDER BY impressions DESC, k.normalized_query ASC
            LIMIT ?
            """,
            ("WORDSTAT-EXP-child", 300),
        )

    def test_semantic_expansion_queue_filters_and_ordering(self) -> None:
        self._assert_query_parity(
            """
            SELECT o.observation_id, o.keyword_id, o.run_id, o.base_phrase,
                   o.impressions, k.normalized_query, k.display_query
            FROM keyword_observations o
            JOIN keywords k ON k.keyword_id = o.keyword_id
            WHERE o.region_id = ? AND o.impressions >= ? AND o.run_id = ?
            ORDER BY o.impressions DESC, o.collected_at DESC, o.observation_id
            """,
            ("225", 20, "WORDSTAT-EXP-child"),
        )

    def test_semantic_expansion_audit_joins_pipeline_runs(self) -> None:
        self._assert_query_parity(
            """
            SELECT pr.run_id, pr.started_at, pr.finished_at, pr.status, pr.config_json,
                   o.observation_id, o.base_phrase, o.impressions, o.region_id,
                   k.normalized_query, k.display_query
            FROM pipeline_runs pr
            JOIN keyword_observations o ON o.run_id = pr.run_id
            JOIN keywords k ON k.keyword_id = o.keyword_id
            WHERE pr.stage = 'wordstat_collection'
              AND (pr.config_json LIKE '%semantic_expansion_queue%'
                   OR pr.run_id LIKE 'WORDSTAT-EXP-%')
            ORDER BY k.normalized_query, o.impressions DESC
            """
        )

    def test_approved_candidate_preparation_observation_scan(self) -> None:
        self._assert_query_parity(
            """
            SELECT k.normalized_query, k.display_query, o.region_id, o.run_id,
                   o.base_phrase, o.impressions, o.observation_id, o.collected_at
            FROM keyword_observations o
            JOIN keywords k ON k.keyword_id=o.keyword_id
            WHERE o.region_id=?
            ORDER BY k.normalized_query, o.impressions DESC, o.collected_at DESC
            """,
            ("225",),
        )

    def test_approved_enqueue_exact_observation_id_lookup(self) -> None:
        self._assert_query_parity(
            """
            SELECT o.observation_id, o.keyword_id, o.run_id, o.base_phrase,
                   o.region_id, o.impressions, o.collected_at
            FROM keyword_observations o
            JOIN keywords candidate ON candidate.keyword_id=o.keyword_id
            WHERE o.observation_id IN (?, ?)
              AND candidate.normalized_query=? AND o.region_id=?
            """,
            ("obs-1", "obs-2", "стол письменный", "225"),
        )


    def test_semantic_expansion_audit_task_listing(self) -> None:
        self._assert_query_parity(
            """
            SELECT t.task_id, k.display_query, t.status, t.attempts, t.last_error,
                   t.max_impressions, t.region_id, t.source_collection_run_id
            FROM semantic_expansion_tasks t
            JOIN keywords k ON k.keyword_id = t.keyword_id
            WHERE t.source_collection_run_id IS NOT NULL
            ORDER BY t.priority DESC, k.display_query
            """
        )

    def test_approved_candidate_preparation_parent_task_scan(self) -> None:
        self._assert_query_parity(
            """
            SELECT k.normalized_query, t.task_id, t.depth, t.status, t.region_id
            FROM semantic_expansion_tasks t
            JOIN keywords k ON k.keyword_id=t.keyword_id
            WHERE t.region_id=?
            """,
            ("225",),
        )

    def test_approved_enqueue_keyword_and_parent_lookups(self) -> None:
        self._assert_query_parity(
            "SELECT keyword_id, display_query FROM keywords WHERE normalized_query=?",
            ("стол письменный",),
        )
        self._assert_query_parity(
            "SELECT keyword_id FROM keywords WHERE normalized_query=?",
            ("рабочий стол",),
        )

    def test_approved_enqueue_parent_task_and_existing_task_lookups(self) -> None:
        self._assert_query_parity(
            """
            SELECT task_id, depth, status, root_keyword_id
            FROM semantic_expansion_tasks
            WHERE keyword_id=? AND region_id=?
            """,
            ("kw-table", "225"),
        )
        self._assert_query_parity(
            """
            SELECT task_id, depth, status
            FROM semantic_expansion_tasks
            WHERE keyword_id=? AND region_id=?
            """,
            ("kw-desk", "225"),
        )

    def test_approved_enqueue_source_pipeline_run_lookup(self) -> None:
        self._assert_query_parity(
            "SELECT 1 FROM pipeline_runs WHERE run_id=?",
            ("WORDSTAT-EXP-child",),
        )


    def test_semantic_expansion_queue_parent_and_duplicate_task_lookups(self) -> None:
        self._assert_query_parity(
            """
            SELECT root_keyword_id, depth FROM semantic_expansion_tasks
            WHERE keyword_id = ? AND region_id = ?
            """,
            ("kw-table", "225"),
        )
        self._assert_query_parity(
            """
            SELECT task_id FROM semantic_expansion_tasks
            WHERE keyword_id = ? AND region_id = ?
            """,
            ("kw-desk", "225"),
        )


    def test_semantic_analyzer_latest_successful_source_run(self) -> None:
        self._assert_query_parity(
            """
            SELECT run_id FROM pipeline_runs
            WHERE stage = 'wordstat_collection' AND status = 'succeeded'
            ORDER BY finished_at DESC, started_at DESC LIMIT 1
            """
        )

    def test_semantic_expansion_queue_latest_region_source_run(self) -> None:
        self._assert_query_parity(
            """
            SELECT run_id FROM keyword_observations WHERE region_id = ?
            ORDER BY collected_at DESC, run_id DESC LIMIT 1
            """,
            ("225",),
        )


if __name__ == "__main__":
    unittest.main()
