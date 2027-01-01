from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from scripts.storage.lineage_migration_preflight import (
    build_lineage_migration_preflight_report,
)
from scripts.storage.observation_catalog import ensure_catalog_schema, reconcile_partition_catalog
from scripts.storage.partitioned_wordstat import export_run_partition


class LineageMigrationPreflightTests(unittest.TestCase):
    def _database(self):
        db = sqlite3.connect(":memory:")
        db.execute("PRAGMA foreign_keys = OFF")
        ensure_catalog_schema(db)
        db.executescript("""
            CREATE TABLE semantic_expansion_tasks (
                task_id TEXT PRIMARY KEY, region_id TEXT NOT NULL
            );
            CREATE TABLE keyword_observations (observation_id TEXT PRIMARY KEY);
            INSERT INTO keyword_observations VALUES ('obs-1');
            CREATE TABLE semantic_expansion_lineage (
                task_id TEXT NOT NULL, parent_keyword_id TEXT NOT NULL,
                source_observation_id TEXT,
                source_run_id TEXT,
                FOREIGN KEY(source_observation_id)
                    REFERENCES keyword_observations(observation_id)
            );
            INSERT INTO semantic_expansion_tasks VALUES ('task-1', '225');
        """)
        db.execute(
            """INSERT INTO semantic_expansion_lineage
               VALUES ('task-1', 'KW-1', 'obs-1', 'run-1')"""
        )
        return db

    def _partition(self, root: Path):
        source = root / "source.sqlite"
        src = sqlite3.connect(source)
        src.execute("""
            CREATE TABLE keyword_observations (
                observation_id TEXT PRIMARY KEY, keyword_id TEXT NOT NULL,
                run_id TEXT NOT NULL, base_phrase TEXT NOT NULL,
                region_id TEXT NOT NULL, impressions INTEGER NOT NULL,
                collected_at TEXT NOT NULL, source_file TEXT, source_row INTEGER
            )
        """)
        src.execute("""
            INSERT INTO keyword_observations VALUES
            ('obs-1', 'KW-1', 'run-1', 'Parent', '225', 10,
             '2026-01-01', 'source.csv', 2)
        """)
        src.commit()
        src.close()
        directory = root / "partitions"
        export_run_partition(source, directory, "run-1")
        return directory

    def test_ready_report_is_read_only_and_checks_partition_bytes(self):
        db = self._database()
        with tempfile.TemporaryDirectory() as tmp:
            directory = self._partition(Path(tmp))
            reconcile_partition_catalog(
                db, directory,
                storage_locator_for=lambda entry: "github-release://verified/" + entry["file"],
                verified_at="2026-12-20T00:00:00Z",
            )
            before = (
                db.execute("SELECT COUNT(*) FROM observation_partitions").fetchone()[0],
                db.execute("SELECT COUNT(*) FROM observation_index").fetchone()[0],
            )
            report = build_lineage_migration_preflight_report(db, directory)
            after = (
                db.execute("SELECT COUNT(*) FROM observation_partitions").fetchone()[0],
                db.execute("SELECT COUNT(*) FROM observation_index").fetchone()[0],
            )
        self.assertTrue(report["ready"], report["blockers"])
        self.assertEqual(report["lineage_foreign_key"]["target"], "legacy_payload")
        self.assertEqual(report["lineage"]["required_source_runs"], ["run-1"])
        self.assertEqual(before, after)
        db.close()

    def test_invalid_partition_directory_fails_closed(self):
        db = self._database()
        with tempfile.TemporaryDirectory() as tmp:
            not_a_directory = Path(tmp) / "registry.sqlite"
            not_a_directory.write_bytes(b"not a directory")
            report = build_lineage_migration_preflight_report(db, not_a_directory)
        self.assertFalse(report["ready"])
        self.assertEqual(report["partitions"]["manifest_status"], "invalid")
        self.assertTrue(report["partitions"]["manifest_error"])
        db.close()

    def test_reports_missing_observation_and_blocks(self):
        db = self._database()
        report = build_lineage_migration_preflight_report(db)
        self.assertFalse(report["ready"])
        self.assertEqual(report["lineage"]["missing_observations"][0]["observation_id"], "obs-1")
        self.assertIn("partition files were not checked; provide restored partition_dir", report["blockers"])
        db.close()

    def test_reports_parent_region_and_run_mismatch(self):
        db = self._database()
        db.execute("""
            INSERT INTO observation_partitions
            VALUES ('p1','run-wrong','p.sqlite',1,1,?, 'release://p','verified')
        """, ("a" * 64,))
        db.execute("""
            INSERT INTO observation_index
            VALUES ('obs-1','KW-WRONG','999','run-wrong','p1')
        """)
        report = build_lineage_migration_preflight_report(db)
        self.assertEqual(
            report["lineage"]["provenance_mismatches"][0]["fields"],
            ["parent_keyword_id", "task_region_id", "source_run_id"],
        )
        self.assertFalse(report["ready"])
        db.close()


    def test_unmanifested_sqlite_sidecar_blocks_readiness(self):
        db = self._database()
        with tempfile.TemporaryDirectory() as tmp:
            directory = self._partition(Path(tmp))
            reconcile_partition_catalog(
                db, directory,
                storage_locator_for=lambda entry: "github-release://verified/" + entry["file"],
                verified_at="2026-12-20T00:00:00Z",
            )
            partition = next(path for path in directory.glob("*.sqlite") if path.name != ".partition-manifest.lock.sqlite")
            (directory / (partition.name + "-wal")).write_bytes(b"untrusted wal")
            report = build_lineage_migration_preflight_report(db, directory)
        self.assertFalse(report["ready"])
        self.assertIn(
            partition.name + "-wal",
            report["partitions"]["untracked_partition_files"],
        )
        self.assertTrue(any("undeclared files or directories" in item for item in report["blockers"]))
        db.close()

    def test_manifest_symlink_blocks_readiness(self):
        db = self._database()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            directory = self._partition(root)
            manifest = directory / "manifest.json"
            target = root / "manifest-copy.json"
            target.write_bytes(manifest.read_bytes())
            manifest.unlink()
            try:
                manifest.symlink_to(target)
            except (OSError, NotImplementedError):
                db.close()
                self.skipTest("symlinks are unavailable on this platform")
            report = build_lineage_migration_preflight_report(db, directory)
        self.assertFalse(report["ready"])
        self.assertEqual(report["partitions"]["manifest_status"], "invalid")
        db.close()

if __name__ == "__main__":
    unittest.main()
