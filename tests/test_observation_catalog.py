from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from scripts.storage.observation_catalog import (
    backfill_lineage_observation_index, ensure_catalog_schema,
    register_partition, verify_lineage_observation_index,
)
from scripts.storage.partitioned_wordstat import export_run_partition


class ObservationCatalogTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        ensure_catalog_schema(self.db)
        self.db.execute("""
            CREATE TABLE semantic_expansion_lineage (
                task_id TEXT NOT NULL,
                source_observation_id TEXT,
                FOREIGN KEY(source_observation_id)
                    REFERENCES observation_index(observation_id)
            )
        """)

    def tearDown(self):
        self.db.close()

    def register(self, **overrides):
        values = dict(
            partition_id="partition-run-1", run_id="run-1",
            file_name="wordstat-run-1.sqlite", schema_version=1, row_count=2,
            sha256="a" * 64, storage_locator="github-release://run-1/asset",
            verified_at="2026-12-18T18:00:00Z",
            observation_records=[("obs-1", "KW-1", "225"), ("obs-2", "KW-2", "225")],
        )
        values.update(overrides)
        return register_partition(self.db, **values)

    def test_catalog_and_identity_index(self):
        self.assertEqual(self.register(), "registered")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM observation_index").fetchone()[0], 2)
        row = self.db.execute(
            "SELECT run_id, partition_id, keyword_id, region_id FROM observation_index WHERE observation_id='obs-1'"
        ).fetchone()
        self.assertEqual(tuple(row), ("run-1", "partition-run-1", "KW-1", "225"))

    def test_verified_reconciliation_backfills_all_null_legacy_provenance(self):
        self.register()
        self.db.execute(
            "UPDATE observation_index SET keyword_id=NULL, region_id=NULL"
        )
        self.assertEqual(self.register(), "already_registered")
        rows = self.db.execute(
            "SELECT observation_id, keyword_id, region_id FROM observation_index ORDER BY observation_id"
        ).fetchall()
        self.assertEqual(
            [tuple(row) for row in rows],
            [("obs-1", "KW-1", "225"), ("obs-2", "KW-2", "225")],
        )

    def test_three_column_schema_upgrade_preserves_existing_index_rows(self):
        self.db.execute("DROP TABLE observation_index")
        self.db.execute("""
            CREATE TABLE observation_index (
                observation_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                partition_id TEXT NOT NULL,
                FOREIGN KEY (partition_id, run_id)
                    REFERENCES observation_partitions(partition_id, run_id)
            )
        """)
        self.db.execute(
            """INSERT INTO observation_partitions(
                   partition_id, run_id, file_name, schema_version, row_count,
                   sha256, storage_locator, verified_at
               ) VALUES ('partition-run-1','run-1','wordstat-run-1.sqlite',1,2,?,?,?)""",
            ("a" * 64, "github-release://run-1/asset", "2026-12-18T18:00:00Z"),
        )
        self.db.executemany(
            "INSERT INTO observation_index(observation_id,run_id,partition_id) VALUES (?,?,?)",
            [("obs-1","run-1","partition-run-1"), ("obs-2","run-1","partition-run-1")],
        )
        ensure_catalog_schema(self.db)
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(observation_index)")}
        self.assertTrue({"keyword_id", "region_id"}.issubset(columns))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM observation_index").fetchone()[0], 2)
        self.assertEqual(self.register(), "already_registered")

    def test_partial_legacy_provenance_is_not_silently_repaired(self):
        self.register()
        self.db.execute(
            "UPDATE observation_index SET keyword_id=NULL WHERE observation_id='obs-1'"
        )
        with self.assertRaisesRegex(ValueError, "different observation provenance"):
            self.register()

    def test_exact_retry_rejects_changed_keyword_or_region_provenance(self):
        self.register()
        with self.assertRaisesRegex(ValueError, "provenance"):
            self.register(observation_records=[("obs-1", "KW-WRONG", "225"), ("obs-2", "KW-2", "225")])

    def test_lineage_can_reference_compact_identity(self):
        self.register()
        self.db.execute("INSERT INTO semantic_expansion_lineage VALUES ('task-1', 'obs-1')")
        self.assertEqual(
            self.db.execute("SELECT source_observation_id FROM semantic_expansion_lineage").fetchone()[0],
            "obs-1",
        )

    def test_exact_retry_is_idempotent(self):
        self.assertEqual(self.register(), "registered")
        self.assertEqual(self.register(), "already_registered")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM observation_partitions").fetchone()[0], 1)

    def test_changed_metadata_or_ids_are_rejected(self):
        self.register()
        with self.assertRaisesRegex(ValueError, "different metadata"):
            self.register(sha256="b" * 64)
        with self.assertRaisesRegex(ValueError, "different observation IDs"):
            self.register(observation_records=[("obs-1", "KW-1", "225"), ("obs-3", "KW-3", "225")])

    def test_duplicate_ids_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "duplicate observation IDs"):
            self.register(observation_records=[("obs-1", "KW-1", "225"), ("obs-1", "KW-1", "225")])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM observation_partitions").fetchone()[0], 0)

    def test_manifest_row_count_mismatch_fails_before_writing(self):
        with self.assertRaisesRegex(ValueError, "row_count mismatch"):
            self.register(row_count=3)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM observation_index").fetchone()[0], 0)

    def test_global_observation_id_collision_rolls_back(self):
        self.register()
        with self.assertRaises(sqlite3.IntegrityError):
            self.register(partition_id="partition-run-2", run_id="run-2",
                          file_name="wordstat-run-2.sqlite",
                          observation_records=[("obs-3", "KW-3", "225"), ("obs-1", "KW-1", "225")])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM observation_partitions").fetchone()[0], 1)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM observation_index").fetchone()[0], 2)

    def test_lineage_rejects_unknown_observation(self):
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute("INSERT INTO semantic_expansion_lineage VALUES ('task-2', 'missing')")

    def test_shadow_rebuild_preserves_lineage_before_payload_table_removal(self):
        self.register()
        self.db.execute("DROP TABLE semantic_expansion_lineage")
        self.db.execute("""
            CREATE TABLE keyword_observations (
                observation_id TEXT PRIMARY KEY
            )
        """)
        self.db.execute("""
            CREATE TABLE semantic_expansion_lineage (
                task_id TEXT NOT NULL,
                source_observation_id TEXT,
                FOREIGN KEY(source_observation_id)
                    REFERENCES keyword_observations(observation_id)
            )
        """)
        self.db.executemany(
            "INSERT INTO keyword_observations VALUES (?)",
            [("obs-1",), ("obs-2",)],
        )
        self.db.execute(
            "INSERT INTO semantic_expansion_lineage VALUES ('task-legacy', 'obs-1')"
        )
        self.db.commit()

        # SQLite requires foreign_keys to be disabled before the migration transaction.
        self.db.execute("PRAGMA foreign_keys = OFF")
        self.assertEqual(self.db.execute("PRAGMA foreign_keys").fetchone()[0], 0)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self.db.execute("""
                CREATE TABLE semantic_expansion_lineage_v2 (
                    task_id TEXT NOT NULL,
                    source_observation_id TEXT,
                    FOREIGN KEY(source_observation_id)
                        REFERENCES observation_index(observation_id)
                )
            """)
            self.db.execute("""
                INSERT INTO semantic_expansion_lineage_v2(task_id, source_observation_id)
                SELECT task_id, source_observation_id
                FROM semantic_expansion_lineage
            """)
            self.db.execute("DROP TABLE semantic_expansion_lineage")
            self.db.execute(
                "ALTER TABLE semantic_expansion_lineage_v2 RENAME TO semantic_expansion_lineage"
            )
            self.db.execute("DROP TABLE keyword_observations")
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise
        finally:
            self.db.execute("PRAGMA foreign_keys = ON")

        self.assertEqual(self.db.execute("PRAGMA foreign_keys").fetchone()[0], 1)
        self.assertEqual(self.db.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertEqual(
            self.db.execute("SELECT source_observation_id FROM semantic_expansion_lineage").fetchone()[0],
            "obs-1",
        )
        self.assertIsNone(self.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='keyword_observations'"
        ).fetchone())


    def _lineage_backfill_fixture(self, *, keyword_id="KW-1", region_id="225", run_id="run-1"):
        self.db.execute("DROP TABLE semantic_expansion_lineage")
        self.db.execute("""
            CREATE TABLE semantic_expansion_tasks (
                task_id TEXT PRIMARY KEY, region_id TEXT NOT NULL
            )
        """)
        self.db.execute("""
            CREATE TABLE semantic_expansion_lineage (
                task_id TEXT NOT NULL, parent_keyword_id TEXT NOT NULL,
                source_observation_id TEXT, source_run_id TEXT
            )
        """)
        self.db.execute(
            "INSERT INTO semantic_expansion_tasks VALUES ('task-1', '225')"
        )
        self.db.execute(
            "INSERT INTO semantic_expansion_lineage VALUES ('task-1', ?, 'obs-1', ?)",
            (keyword_id, run_id),
        )
        # The backfill API deliberately requires a quiescent connection.
        self.db.commit()

    def _write_verified_partition_fixture(self, root: Path, *, keyword_id="KW-1", region_id="225"):
        source = root / "source.sqlite"
        connection = sqlite3.connect(source)
        connection.execute("""
            CREATE TABLE keyword_observations (
                observation_id TEXT PRIMARY KEY, keyword_id TEXT NOT NULL,
                run_id TEXT NOT NULL, base_phrase TEXT NOT NULL,
                region_id TEXT NOT NULL, impressions INTEGER NOT NULL,
                collected_at TEXT NOT NULL, source_file TEXT, source_row INTEGER
            )
        """)
        connection.execute(
            "INSERT INTO keyword_observations VALUES "
            "('obs-1', ?, 'run-1', 'Parent', ?, 10, '2026-01-01', 'source.csv', 2)",
            (keyword_id, region_id),
        )
        connection.commit()
        connection.close()
        partition_dir = root / "partitions"
        export_run_partition(source, partition_dir, "run-1")
        return partition_dir

    def test_lineage_backfill_registers_and_verifies_exact_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self._lineage_backfill_fixture()
            partition_dir = self._write_verified_partition_fixture(root)
            result = backfill_lineage_observation_index(
                self.db, partition_dir,
                storage_locator_for=lambda entry: "github-release://verified/" + entry["file"],
                verified_at="2026-12-20T00:00:00Z",
            )
            self.assertEqual(result["required_source_runs"], 1)
            self.assertEqual(result["lineage_rows_checked"], 1)
            self.assertEqual(result["distinct_observations_checked"], 1)
            self.assertEqual(verify_lineage_observation_index(self.db)["missing_observations"], 0)

    def test_lineage_backfill_rejects_keyword_or_region_mismatch(self):
        for keyword_id, region_id in (("KW-WRONG", "225"), ("KW-1", "999")):
            with self.subTest(keyword_id=keyword_id, region_id=region_id):
                db = sqlite3.connect(":memory:")
                db.row_factory = sqlite3.Row
                ensure_catalog_schema(db)
                db.execute("""
                    CREATE TABLE semantic_expansion_tasks (
                        task_id TEXT PRIMARY KEY, region_id TEXT NOT NULL
                    )
                """)
                db.execute("""
                    CREATE TABLE semantic_expansion_lineage (
                        task_id TEXT NOT NULL, parent_keyword_id TEXT NOT NULL,
                        source_observation_id TEXT, source_run_id TEXT
                    )
                """)
                db.execute("INSERT INTO semantic_expansion_tasks VALUES ('task-1', '225')")
                db.execute(
                    "INSERT INTO semantic_expansion_lineage VALUES ('task-1', 'KW-1', 'obs-1', 'run-1')"
                )
                with tempfile.TemporaryDirectory() as directory:
                    partition_dir = self._write_verified_partition_fixture(
                        Path(directory), keyword_id=keyword_id, region_id=region_id
                    )
                    db.commit()
                    with self.assertRaisesRegex(RuntimeError, "provenance_mismatches=1"):
                        backfill_lineage_observation_index(
                            db, partition_dir,
                            storage_locator_for=lambda entry: "github-release://verified/" + entry["file"],
                            verified_at="2026-12-20T00:00:00Z",
                        )
                db.close()

    def test_lineage_backfill_rejects_missing_required_run_before_registering(self):
        with tempfile.TemporaryDirectory() as directory:
            self._lineage_backfill_fixture()
            partition_dir = Path(directory)
            partition_dir.mkdir(exist_ok=True)
            (partition_dir / "manifest.json").write_text(
                json.dumps({"schema_version": 1, "partitions": []}),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(RuntimeError, "missing source runs"):
                backfill_lineage_observation_index(
                    self.db, partition_dir,
                    storage_locator_for=lambda entry: "unused",
                    verified_at="2026-12-20T00:00:00Z",
                )
            self.assertEqual(
                self.db.execute("SELECT COUNT(*) FROM observation_partitions").fetchone()[0],
                0,
            )

    def test_lineage_verifier_rejects_active_transaction(self):
        with tempfile.TemporaryDirectory() as directory:
            self._lineage_backfill_fixture()
            partition_dir = self._write_verified_partition_fixture(Path(directory))
            self.db.commit()
            self.db.execute("BEGIN")
            with self.assertRaisesRegex(RuntimeError, "no active transaction"):
                backfill_lineage_observation_index(
                    self.db, partition_dir,
                    storage_locator_for=lambda entry: "loc",
                    verified_at="time",
                )
            self.db.rollback()



if __name__ == "__main__":
    unittest.main()
