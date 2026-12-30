from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from scripts.storage.observation_catalog import (
    ensure_catalog_schema,
    reconcile_partition_catalog,
    verify_partition_catalog,
)
from scripts.storage.partitioned_wordstat import export_run_partition


class PartitionCatalogVerificationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "source.sqlite"
        source = sqlite3.connect(self.source)
        source.execute("""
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
            )
        """)
        source.executemany(
            "INSERT INTO keyword_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("obs-1", "kw-1", "run-1", "Стол", "225", 100, "2026-01-01", "a.csv", 2),
                ("obs-2", "kw-2", "run-1", "Столик", "225", 50, "2026-01-01", "a.csv", 3),
            ],
        )
        source.commit()
        source.close()

        self.partition_dir = self.root / "partitions"
        export_run_partition(self.source, self.partition_dir, "run-1")
        self.registry = sqlite3.connect(self.root / "registry.sqlite")
        self.registry.row_factory = sqlite3.Row
        ensure_catalog_schema(self.registry)
        reconcile_partition_catalog(
            self.registry,
            self.partition_dir,
            storage_locator_for=lambda entry: "github-release://verified/" + entry["file"],
            verified_at="2026-12-26T00:00:00Z",
        )

    def tearDown(self) -> None:
        self.registry.close()
        self.temp.cleanup()

    def test_exact_manifest_partition_catalog_and_index_parity(self) -> None:
        result = verify_partition_catalog(self.registry, self.partition_dir)
        self.assertEqual(result["partitions_checked"], 1)
        self.assertEqual(result["observations_checked"], 2)
        self.assertEqual(result["manifest_catalog_run_mismatches"], 0)
        self.assertEqual(result["observation_provenance_mismatches"], 0)

    def test_wrong_keyword_provenance_in_index_fails_closed(self) -> None:
        self.registry.execute(
            "UPDATE observation_index SET keyword_id='wrong' WHERE observation_id='obs-1'"
        )
        self.registry.commit()
        with self.assertRaisesRegex(RuntimeError, "identity index differs"):
            verify_partition_catalog(self.registry, self.partition_dir)

    def test_wrong_region_provenance_in_index_fails_closed(self) -> None:
        self.registry.execute(
            "UPDATE observation_index SET region_id='999' WHERE observation_id='obs-1'"
        )
        self.registry.commit()
        with self.assertRaisesRegex(RuntimeError, "identity index differs"):
            verify_partition_catalog(self.registry, self.partition_dir)

    def test_missing_catalog_partition_fails_closed(self) -> None:
        self.registry.execute("DELETE FROM observation_index WHERE run_id='run-1'")
        self.registry.execute("DELETE FROM observation_partitions WHERE run_id='run-1'")
        self.registry.commit()
        with self.assertRaisesRegex(RuntimeError, "run inventory mismatch"):
            verify_partition_catalog(self.registry, self.partition_dir)

    def test_extra_catalog_partition_fails_closed(self) -> None:
        self.registry.execute(
            """INSERT INTO observation_partitions(
                   partition_id, run_id, file_name, schema_version, row_count,
                   sha256, storage_locator, verified_at
               ) VALUES ('orphan', 'orphan-run', 'orphan.sqlite', 1, 0, ?, 'loc', 'time')""",
            ("a" * 64,),
        )
        self.registry.commit()
        with self.assertRaisesRegex(RuntimeError, "run inventory mismatch"):
            verify_partition_catalog(self.registry, self.partition_dir)


if __name__ == "__main__":
    unittest.main()
