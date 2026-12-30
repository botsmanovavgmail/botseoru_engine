from __future__ import annotations

import sqlite3
import unittest

from scripts.storage.observation_catalog import ensure_catalog_schema, register_partition
from scripts.storage.partition_release_inventory import verify_partition_release_inventory


class PartitionReleaseInventoryTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        ensure_catalog_schema(self.db)
        register_partition(
            self.db, partition_id="p1", run_id="run-1",
            file_name="wordstat-run-1.sqlite", schema_version=1,
            row_count=0, sha256="a" * 64,
            storage_locator="gh://owner/repo/releases/tag/wordstat-run-1",
            verified_at="2026-12-27T00:00:00Z", observation_records=[],
        )
        self.db.commit()

    def tearDown(self):
        self.db.close()

    def test_exact_release_ref_catalog_inventory_passes(self):
        result = verify_partition_release_inventory(
            self.db, "owner/repo", ["wordstat-run-1"],
            ["refs/tags/wordstat-run-1"],
        )
        self.assertEqual(result["partition_releases_checked"], 1)

    def test_release_without_git_ref_fails(self):
        with self.assertRaisesRegex(RuntimeError, "Release/tag-ref"):
            verify_partition_release_inventory(
                self.db, "owner/repo", ["wordstat-run-1"], [],
            )

    def test_orphan_release_and_ref_fail_against_catalog(self):
        with self.assertRaisesRegex(RuntimeError, "remote/catalog"):
            verify_partition_release_inventory(
                self.db, "owner/repo",
                ["wordstat-run-1", "wordstat-orphan"],
                ["refs/tags/wordstat-run-1", "refs/tags/wordstat-orphan"],
            )

    def test_catalog_partition_missing_remotely_fails(self):
        with self.assertRaisesRegex(RuntimeError, "remote/catalog"):
            verify_partition_release_inventory(self.db, "owner/repo", [], [])

    def test_malformed_partition_tag_fails(self):
        with self.assertRaisesRegex(RuntimeError, "malformed"):
            verify_partition_release_inventory(
                self.db, "owner/repo", ["wordstat-bad/tag"],
                ["refs/tags/wordstat-bad/tag"],
            )

    def test_active_transaction_is_rejected(self):
        self.db.execute("BEGIN")
        with self.assertRaisesRegex(RuntimeError, "no active transaction"):
            verify_partition_release_inventory(
                self.db, "owner/repo", ["wordstat-run-1"],
                ["refs/tags/wordstat-run-1"],
            )


if __name__ == "__main__":
    unittest.main()
