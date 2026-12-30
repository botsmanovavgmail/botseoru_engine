from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.storage.partitioned_runtime_restore import restore_partitioned_runtime


class PartitionedRuntimeRestoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.database = self.root / "registry.sqlite"
        db = sqlite3.connect(self.database)
        db.execute("CREATE TABLE marker (value TEXT)")
        db.execute("INSERT INTO marker VALUES ('snapshot')")
        db.commit()
        db.close()
        self.partitions = self.root / "partitions"

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_bootstrap_database_is_not_accepted(self) -> None:
        with patch(
            "scripts.storage.partitioned_runtime_restore.restore_latest_registry",
            return_value=None,
        ), patch(
            "scripts.storage.partitioned_runtime_restore.restore_partition_corpus"
        ) as restore_corpus:
            with self.assertRaisesRegex(RuntimeError, "unversioned bootstrap"):
                restore_partitioned_runtime(
                    "owner/repo", self.database, self.partitions
                )
            restore_corpus.assert_not_called()

    def test_legacy_snapshot_is_not_accepted(self) -> None:
        snapshot = {
            "checkpoint_status": "legacy_unbound",
            "database": str(self.database),
        }
        with patch(
            "scripts.storage.partitioned_runtime_restore.restore_latest_registry",
            return_value=snapshot,
        ), patch(
            "scripts.storage.partitioned_runtime_restore.restore_partition_corpus"
        ) as restore_corpus:
            with self.assertRaisesRegex(RuntimeError, "marker-v2"):
                restore_partitioned_runtime(
                    "owner/repo", self.database, self.partitions
                )
            restore_corpus.assert_not_called()

    def test_exact_verified_snapshot_is_passed_to_corpus_restore(self) -> None:
        snapshot = {
            "snapshot_id": "snap-1",
            "tag": "wordstat-REGISTRY-snap-1",
            "database": str(self.database),
            "checkpoint_status": "verified",
            "partition_checkpoint": {"sha256": "a" * 64},
        }
        expected_corpus = {"catalog": {"partitions": 2}, "lineage": {"ok": True}}
        observed = {}

        def verify_read_only_connection(connection, repo, partition_dir, **kwargs):
            observed["query_only"] = connection.execute("PRAGMA query_only").fetchone()[0]
            observed["repo"] = repo
            observed["partition_dir"] = partition_dir
            observed["snapshot"] = kwargs["registry_snapshot"]
            return expected_corpus

        with patch(
            "scripts.storage.partitioned_runtime_restore.restore_latest_registry",
            return_value=snapshot,
        ), patch(
            "scripts.storage.partitioned_runtime_restore.restore_partition_corpus",
            side_effect=verify_read_only_connection,
        ) as restore_corpus:
            result = restore_partitioned_runtime(
                "owner/repo", self.database, self.partitions
            )
        self.assertEqual(observed["query_only"], 1)
        self.assertEqual((observed["repo"], observed["partition_dir"]),
                         ("owner/repo", self.partitions))
        self.assertIs(observed["snapshot"], snapshot)
        self.assertIs(restore_corpus.call_args.kwargs["registry_snapshot"], snapshot)
        self.assertEqual(result["status"], "ready")
        self.assertEqual(result["snapshot_id"], "snap-1")
        self.assertEqual(result["partition_corpus"], expected_corpus)

    def test_restore_failure_prevents_ready_result(self) -> None:
        snapshot = {
            "snapshot_id": "snap-2",
            "tag": "wordstat-REGISTRY-snap-2",
            "database": str(self.database),
            "checkpoint_status": "verified",
            "partition_checkpoint": {"sha256": "b" * 64},
        }
        with patch(
            "scripts.storage.partitioned_runtime_restore.restore_latest_registry",
            return_value=snapshot,
        ), patch(
            "scripts.storage.partitioned_runtime_restore.restore_partition_corpus",
            side_effect=RuntimeError("remote inventory mismatch"),
        ):
            with self.assertRaisesRegex(RuntimeError, "remote inventory mismatch"):
                restore_partitioned_runtime(
                    "owner/repo", self.database, self.partitions
                )


if __name__ == "__main__":
    unittest.main()
