from __future__ import annotations

import hashlib
import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path

from scripts.storage.observation_catalog import ensure_catalog_schema, reconcile_partition_catalog
from scripts.storage.partition_corpus_restore import restore_partition_corpus
from scripts.storage.registry_snapshot_store import _registry_catalog_checkpoint
from scripts.storage.partitioned_wordstat import export_run_partition


class PartitionCorpusRestoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "source.sqlite"
        db = sqlite3.connect(self.source)
        db.execute("""CREATE TABLE keyword_observations (
            observation_id TEXT PRIMARY KEY, keyword_id TEXT NOT NULL,
            run_id TEXT NOT NULL, base_phrase TEXT NOT NULL,
            region_id TEXT NOT NULL, impressions INTEGER NOT NULL,
            collected_at TEXT NOT NULL, source_file TEXT, source_row INTEGER
        )""")
        db.executemany(
            "INSERT INTO keyword_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("obs-1", "kw-1", "run-1", "Стол", "225", 10, "2026-01-01", "a.csv", 1),
                ("obs-2", "kw-2", "run-2", "Стул", "225", 20, "2026-01-01", "b.csv", 1),
            ],
        )
        db.commit()
        db.close()

        self.remote = self.root / "remote"
        export_run_partition(self.source, self.remote, "run-1")
        export_run_partition(self.source, self.remote, "run-2")
        self.registry = sqlite3.connect(self.root / "registry.sqlite")
        self.registry.row_factory = sqlite3.Row
        ensure_catalog_schema(self.registry)
        self.registry.execute("CREATE TABLE semantic_expansion_tasks (task_id TEXT PRIMARY KEY, region_id TEXT)")
        self.registry.execute("""CREATE TABLE semantic_expansion_lineage (
            task_id TEXT, parent_keyword_id TEXT, source_observation_id TEXT, source_run_id TEXT
        )""")
        reconcile_partition_catalog(
            self.registry, self.remote,
            storage_locator_for=lambda entry: f"gh://owner/repo/releases/tag/wordstat-{entry['run_id']}",
            verified_at="2026-12-27T00:00:00Z",
        )
        self.registry.commit()
        self.snapshot_binding = {
            "snapshot_id": "test-snapshot",
            "tag": "wordstat-REGISTRY-test-snapshot",
            "database": str((self.root / "registry.sqlite").resolve()),
            "database_sha256": hashlib.sha256((self.root / "registry.sqlite").read_bytes()).hexdigest(),
            "snapshot_identity": {
                "release_id": 77, "tag_name": "wordstat-REGISTRY-test-snapshot",
                "object_sha": "f" * 40, "object_type": "commit",
            },
            "checkpoint_status": "verified",
            "partition_checkpoint": _registry_catalog_checkpoint(self.root / "registry.sqlite"),
        }

    def tearDown(self) -> None:
        self.registry.close()
        self.temp.cleanup()


    def fake_inventory_runner(self, args, **kwargs):
        import json
        if "releases?per_page=100" in args[-1]:
            payload = [[
                {"tag_name": "wordstat-run-1", "draft": False, "prerelease": False},
                {"tag_name": "wordstat-run-2", "draft": False, "prerelease": False},
            ]]
        elif "matching-refs/tags/wordstat-" in args[-1]:
            payload = [[
                {"ref": "refs/tags/wordstat-run-1"},
                {"ref": "refs/tags/wordstat-run-2"},
            ]]
        elif "releases/tags/wordstat-REGISTRY-test-snapshot" in args[-1]:
            payload = {"id": 77, "tag_name": "wordstat-REGISTRY-test-snapshot"}
        elif "git/ref/tags/wordstat-REGISTRY-test-snapshot" in args[-1]:
            payload = {"object": {"sha": "f" * 40, "type": "commit"}}
        else:
            raise AssertionError(f"unexpected command: {args}")
        return type("Result", (), {"stdout": json.dumps(payload)})()

    def fake_downloader(self, repo, run_id, destination, runner=None, return_manifest=False):
        source = self.remote / next(
            entry["file"] for entry in __import__(
                "scripts.storage.partitioned_wordstat", fromlist=["partition_manifest"]
            ).partition_manifest(self.remote) if entry["run_id"] == run_id
        )
        target = Path(destination) / source.name
        shutil.copy2(source, target)
        metadata = {
            "schema_version": 2, "run_id": run_id, "file": source.name,
            "size_bytes": source.stat().st_size,
            "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
            "source_sha256": "a" * 64,
        }
        return (target, metadata) if return_manifest else target

    def test_complete_catalog_is_restored_and_published(self) -> None:
        destination = self.root / "restored"
        result = restore_partition_corpus(
            self.registry, "owner/repo", destination,
            runner=self.fake_inventory_runner, downloader=self.fake_downloader,
            registry_snapshot=self.snapshot_binding,
        )
        self.assertEqual(result["catalog"]["partitions_checked"], 2)
        self.assertTrue((destination / "manifest.json").is_file())
        self.assertEqual(len(list(destination.glob("wordstat-*.sqlite"))), 2)


    def test_inventory_drift_after_download_blocks_publication(self) -> None:
        destination = self.root / "restored"
        calls = {"count": 0}

        def changing_inventory_runner(args, **kwargs):
            import json
            if "releases?per_page=100" in args[-1]:
                calls["count"] += 1
                payload = [[
                    {"tag_name": "wordstat-run-1", "draft": False, "prerelease": False},
                    {"tag_name": "wordstat-run-2", "draft": False, "prerelease": False},
                    *([{"tag_name": "wordstat-orphan", "draft": False, "prerelease": False}] if calls["count"] > 1 else []),
                ]]
            elif "matching-refs/tags/wordstat-" in args[-1]:
                calls["count"] += 1
                payload = [[
                    {"ref": "refs/tags/wordstat-run-1"},
                    {"ref": "refs/tags/wordstat-run-2"},
                    *([{"ref": "refs/tags/wordstat-orphan"}] if calls["count"] > 2 else []),
                ]]
            elif "releases/tags/wordstat-REGISTRY-test-snapshot" in args[-1]:
                payload = {"id": 77, "tag_name": "wordstat-REGISTRY-test-snapshot"}
            elif "git/ref/tags/wordstat-REGISTRY-test-snapshot" in args[-1]:
                payload = {"object": {"sha": "f" * 40, "type": "commit"}}
            else:
                raise AssertionError(f"unexpected command: {args}")
            return type("Result", (), {"stdout": json.dumps(payload)})()

        with self.assertRaisesRegex(RuntimeError, "remote/catalog"):
            restore_partition_corpus(
                self.registry, "owner/repo", destination,
                runner=changing_inventory_runner, downloader=self.fake_downloader,
                registry_snapshot=self.snapshot_binding,
            )
        self.assertFalse(destination.exists())


    def test_restore_requires_verified_snapshot_context(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "verified registry snapshot context"):
            restore_partition_corpus(
                self.registry, "owner/repo", self.root / "missing-context",
                runner=self.fake_inventory_runner, downloader=self.fake_downloader,
            )

    def test_restore_rejects_registry_bytes_changed_after_snapshot_binding(self) -> None:
        self.registry.execute("UPDATE observation_partitions SET row_count=row_count+1 WHERE run_id='run-1'")
        self.registry.commit()
        with self.assertRaisesRegex(RuntimeError, "database bytes differ"):
            restore_partition_corpus(
                self.registry, "owner/repo", self.root / "changed-registry",
                runner=self.fake_inventory_runner, downloader=self.fake_downloader,
                registry_snapshot=self.snapshot_binding,
            )

    def test_failure_leaves_destination_unpublished(self) -> None:
        destination = self.root / "restored"

        def fail_on_second(repo, run_id, target, runner=None, return_manifest=False):
            if run_id == "run-2":
                raise RuntimeError("simulated interrupted restore")
            return self.fake_downloader(repo, run_id, target, runner, return_manifest)

        with self.assertRaisesRegex(RuntimeError, "interrupted restore"):
            restore_partition_corpus(
                self.registry, "owner/repo", destination,
                runner=self.fake_inventory_runner, downloader=fail_on_second,
                registry_snapshot=self.snapshot_binding,
            )
        self.assertFalse(destination.exists())


if __name__ == "__main__":
    unittest.main()
