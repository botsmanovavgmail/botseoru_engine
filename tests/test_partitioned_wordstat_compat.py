from __future__ import annotations

import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from scripts.storage.partitioned_wordstat import export_run_partition
from scripts.storage.partitioned_wordstat_compat import (use_partitioned_observations, use_verified_partitioned_observations)


class PartitionedWordstatCompatibilityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.registry = self.root / "registry.sqlite"
        self.partitions = self.root / "partitions"
        db = sqlite3.connect(self.registry)
        db.row_factory = sqlite3.Row
        db.executescript("""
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
            CREATE TABLE audit_log (message TEXT NOT NULL);
        """)
        db.executemany("INSERT INTO keywords VALUES (?, ?, ?)", [
            ("kw-1", "стол", "Стол"),
            ("kw-2", "столик", "Столик"),
            ("kw-3", "кухня", "Кухня"),
        ])
        db.executemany(
            "INSERT INTO pipeline_runs(run_id, stage, status, started_at, finished_at, config_json) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            [
                ("run-A", "wordstat_collection", "succeeded", "2026-12-18T10:00:00Z",
                 "2026-12-18T10:01:00Z", '{"source":"semantic_expansion_queue"}'),
                ("run-B", "wordstat_collection", "succeeded", "2026-12-18T11:00:00Z",
                 "2026-12-18T11:01:00Z", '{"source":"semantic_expansion_queue"}'),
            ],
        )
        db.executemany("INSERT INTO keyword_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", [
            ("obs-1", "kw-1", "run-A", "стол", "225", 100, "2026-12-18T10:00:00Z", "a.csv", 2),
            ("obs-2", "kw-2", "run-A", "стол", "225", 50, "2026-12-18T10:00:00Z", "a.csv", 3),
            ("obs-3", "kw-1", "run-B", "стол", "225", 120, "2026-12-18T11:00:00Z", "b.csv", 2),
            ("obs-4", "kw-3", "run-B", "кухня", "213", 25, "2026-12-18T11:00:00Z", "b.csv", 3),
        ])
        db.commit()
        db.close()
        export_run_partition(self.registry, self.partitions, "run-A")
        export_run_partition(self.registry, self.partitions, "run-B")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def _queries(self, db: sqlite3.Connection) -> list[list[tuple]]:
        statements = [
            ("SELECT observation_id, run_id, impressions FROM keyword_observations "
             "WHERE region_id=? AND impressions>=? "
             "ORDER BY impressions DESC, collected_at DESC, observation_id", ("225", 40)),
            ("SELECT k.keyword_id, k.normalized_query, k.display_query, "
             "MAX(o.impressions) AS impressions "
             "FROM keyword_observations AS o JOIN keywords AS k ON k.keyword_id=o.keyword_id "
             "WHERE o.run_id=? "
             "GROUP BY k.keyword_id, k.normalized_query, k.display_query "
             "ORDER BY impressions DESC, k.normalized_query ASC LIMIT ?", ("run-B", 10)),
            ("SELECT pr.run_id, pr.started_at, pr.finished_at, pr.status, pr.config_json, "
             "o.observation_id, o.base_phrase, o.impressions, o.region_id, "
             "k.normalized_query, k.display_query "
             "FROM pipeline_runs pr JOIN keyword_observations o ON o.run_id=pr.run_id "
             "JOIN keywords k ON k.keyword_id=o.keyword_id "
             "WHERE pr.stage='wordstat_collection' "
             "AND (pr.config_json LIKE '%semantic_expansion_queue%' "
             "OR pr.run_id LIKE 'WORDSTAT-EXP-%') "
             "AND pr.run_id IN (?, ?) "
             "ORDER BY k.normalized_query, o.impressions DESC", ("run-A", "run-B")),
            ("SELECT COUNT(*), SUM(impressions), COUNT(DISTINCT run_id) "
             "FROM keyword_observations", ()),
            ("SELECT k.normalized_query, k.display_query, o.region_id, o.run_id, "
             "o.base_phrase, o.impressions, o.observation_id, o.collected_at "
             "FROM keyword_observations o JOIN keywords k ON k.keyword_id=o.keyword_id "
             "WHERE o.region_id=? "
             "ORDER BY k.normalized_query, o.impressions DESC, o.collected_at DESC",
             ("225",)),
            ("SELECT o.observation_id, o.keyword_id, o.run_id, o.base_phrase, "
             "o.impressions, o.collected_at "
             "FROM keyword_observations o JOIN keywords candidate "
             "ON candidate.keyword_id=o.keyword_id "
             "WHERE o.observation_id IN (?, ?) AND candidate.normalized_query=? "
             "AND o.region_id=?", ("obs-1", "obs-2", "стол", "225")),
            ("SELECT run_id FROM keyword_observations WHERE region_id=? "
             "ORDER BY collected_at DESC, run_id DESC LIMIT 1", ("225",)),
            ("SELECT o.observation_id, o.keyword_id, o.run_id, o.base_phrase, "
             "o.impressions, k.normalized_query, k.display_query "
             "FROM keyword_observations o JOIN keywords k ON k.keyword_id=o.keyword_id "
             "WHERE o.region_id=? AND o.impressions>=? AND o.run_id=? "
             "ORDER BY o.impressions DESC, o.collected_at DESC, o.observation_id",
             ("225", 40, "run-B")),
        ]
        return [
            [tuple(row) for row in db.execute(sql, params).fetchall()]
            for sql, params in statements
        ]

    def test_existing_sql_returns_same_results(self) -> None:
        original = sqlite3.connect(self.registry)
        original.row_factory = sqlite3.Row
        expected = self._queries(original)
        original.close()

        registry = sqlite3.connect(self.registry)
        registry.row_factory = sqlite3.Row
        try:
            with use_partitioned_observations(registry, self.partitions) as db:
                self.assertEqual(self._queries(db), expected)
        finally:
            registry.close()

    def test_verified_reader_runs_catalog_gate_before_exposing_temp_table(self) -> None:
        registry = sqlite3.connect(self.registry)
        try:
            with patch("scripts.storage.observation_catalog.verify_partition_catalog") as verify:
                with use_verified_partitioned_observations(registry, self.partitions) as db:
                    verify.assert_called_once_with(registry, self.partitions)
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0], 4)
        finally:
            registry.close()

    def test_registry_writes_remain_on_main_database(self) -> None:
        registry = sqlite3.connect(self.registry)
        try:
            with use_partitioned_observations(registry, self.partitions):
                registry.execute("INSERT INTO audit_log VALUES ('partition mode')")
                self.assertEqual(
                    registry.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0],
                    4,
                )
            registry.commit()
        finally:
            registry.close()

        check = sqlite3.connect(self.registry)
        try:
            self.assertEqual(check.execute("SELECT COUNT(*) FROM audit_log").fetchone()[0], 1)
            self.assertEqual(check.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0], 4)
        finally:
            check.close()

    def test_temp_table_is_removed_after_exception(self) -> None:
        registry = sqlite3.connect(self.registry)
        try:
            with self.assertRaisesRegex(ValueError, "consumer failed"):
                with use_partitioned_observations(registry, self.partitions):
                    raise ValueError("consumer failed")
            self.assertIsNone(registry.execute(
                "SELECT name FROM sqlite_temp_master WHERE name='keyword_observations'"
            ).fetchone())
            self.assertEqual(registry.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0], 4)
        finally:
            registry.close()

    def test_temp_table_is_removed_when_partition_population_fails(self) -> None:
        partition = next(self.partitions.glob("wordstat-*.sqlite"))
        with partition.open("ab") as stream:
            stream.write(b"tamper")
        registry = sqlite3.connect(self.registry)
        try:
            with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
                with use_partitioned_observations(registry, self.partitions):
                    self.fail("consumer must not be entered when population fails")
            self.assertIsNone(registry.execute(
                "SELECT name FROM sqlite_temp_master WHERE name='keyword_observations'"
            ).fetchone())
            self.assertEqual(
                registry.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0],
                4,
            )
        finally:
            registry.close()

    def test_extra_partition_directory_entry_fails_closed(self) -> None:
        unexpected = self.partitions / "untracked.tmp"
        unexpected.write_text("not a partition", encoding="utf-8")
        registry = sqlite3.connect(self.registry)
        try:
            with self.assertRaisesRegex(RuntimeError, "inventory mismatch"):
                with use_partitioned_observations(registry, self.partitions):
                    self.fail("reader must reject undeclared directory entries")
            self.assertIsNone(registry.execute(
                "SELECT name FROM sqlite_temp_master WHERE name='keyword_observations'"
            ).fetchone())
        finally:
            registry.close()

    def test_symlinked_partition_is_rejected_even_when_target_is_valid(self) -> None:
        partition = next(self.partitions.glob("wordstat-*.sqlite"))
        real_partition = self.root / "real-partition.sqlite"
        partition.rename(real_partition)
        partition.symlink_to(real_partition)
        registry = sqlite3.connect(self.registry)
        try:
            with self.assertRaisesRegex(RuntimeError, "missing or unsafe"):
                with use_partitioned_observations(registry, self.partitions):
                    self.fail("reader must reject symlinked partition files")
        finally:
            registry.close()

    def test_nested_activation_is_rejected_without_removing_outer_table(self) -> None:
        registry = sqlite3.connect(self.registry)
        try:
            with use_partitioned_observations(registry, self.partitions):
                with self.assertRaisesRegex(RuntimeError, "already active"):
                    with use_partitioned_observations(registry, self.partitions):
                        self.fail("nested activation must not be entered")
                self.assertEqual(
                    registry.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0],
                    4,
                )
            self.assertIsNone(registry.execute(
                "SELECT name FROM sqlite_temp_master WHERE name='keyword_observations'"
            ).fetchone())
        finally:
            registry.close()


if __name__ == "__main__":
    unittest.main()
