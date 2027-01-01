from __future__ import annotations

import json
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.storage import registry_snapshot_store as store
from tests.test_github_release_store import FakeGh


class RegistrySnapshotStoreTests(unittest.TestCase):
    def setUp(self):
        self._identity_patch = patch.object(
            store, "_snapshot_identity", side_effect=self.identity_for_tag
        )
        self._identity_mock = self._identity_patch.start()
        self._publish_guard_patch = patch.object(
            store, "_verify_publishable_registry_snapshot",
            return_value={"status": "verified", "queue_replay_required": 0},
        )
        self._publish_guard_mock = self._publish_guard_patch.start()
        self._parent_guard = store._verify_registry_snapshot_descends_from_parent
        self._parent_guard_patch = patch.object(
            store, "_verify_registry_snapshot_descends_from_parent"
        )
        self._parent_guard_mock = self._parent_guard_patch.start()

    def identity_for_tag(self, repo, tag, runner):
        release_ids = {
            "wordstat-REGISTRY-race": 101,
            "wordstat-REGISTRY-recreated": 201,
            "wordstat-REGISTRY-type-race": 202,
            "wordstat-REGISTRY-deleted": 203,
            "wordstat-REGISTRY-last-check": 204,
            "wordstat-REGISTRY-run-new": 2,
            "wordstat-REGISTRY-run-newest": 1001,
            "wordstat-REGISTRY-independent-one": 1,
            "wordstat-REGISTRY-independent-two": 2,
            "wordstat-REGISTRY-bad": 9,
            "wordstat-REGISTRY-new": 10,
            "wordstat-REGISTRY-committed": 5,
            "wordstat-REGISTRY-z-older": 900,
            "wordstat-REGISTRY-a-newer": 901,
            "wordstat-REGISTRY-older": 13,
            "wordstat-REGISTRY-newer": 14,
            "wordstat-REGISTRY-duplicate": 15,
        }
        return {
            "release_id": release_ids.get(tag, 1), "tag_name": tag,
            "object_sha": "a" * 40, "object_type": "commit",
        }

    def tearDown(self):
        self._parent_guard_patch.stop()
        self._publish_guard_patch.stop()
        self._identity_patch.stop()

    def make_db(self, path: Path, value: str = "ok") -> Path:
        connection = sqlite3.connect(path)
        try:
            connection.execute("CREATE TABLE IF NOT EXISTS sample(value TEXT)")
            connection.execute("DELETE FROM sample")
            connection.execute("INSERT INTO sample(value) VALUES (?)", (value,))
            connection.commit()
        finally:
            connection.close()
        return path

    def test_consistent_snapshot_is_a_valid_independent_database(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = self.make_db(root / "source.sqlite", "committed")
            snapshot = store.create_consistent_snapshot(source, root / "snapshot.sqlite")
            self.assertTrue(snapshot.is_file())
            with sqlite3.connect(snapshot) as connection:
                self.assertEqual(connection.execute("SELECT value FROM sample").fetchone()[0], "committed")
                self.assertEqual(connection.execute("PRAGMA integrity_check").fetchone()[0], "ok")


    def test_consistent_snapshot_cleans_unique_temp_when_backup_setup_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = self.make_db(root / "source.sqlite", "source")
            target = self.make_db(root / "snapshot.sqlite", "keep target")
            real_connect = sqlite3.connect
            calls = []

            def fail_target_connection(*args, **kwargs):
                calls.append(args[0])
                if len(calls) == 1:
                    return real_connect(*args, **kwargs)
                raise RuntimeError("simulated target connection failure")

            with patch.object(store.sqlite3, "connect", side_effect=fail_target_connection):
                with self.assertRaisesRegex(RuntimeError, "target connection failure"):
                    store.create_consistent_snapshot(source, target)

            self.assertEqual(len(calls), 2)
            self.assertEqual(list(root.glob(".snapshot.sqlite.*.snapshot")), [])
            with sqlite3.connect(target) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep target",
                )


    def test_restore_returns_none_only_for_empty_registry_release_listing(self):
        with patch.object(store, "_run", side_effect=["[[]]", "[]"]):
            self.assertIsNone(store.restore_latest_registry("owner/repo", "/tmp/unused-registry.sqlite"))

    def test_restore_preserves_current_database_when_git_tag_identity_changes_after_download(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "new snapshot")
            destination = self.make_db(root / "registry.sqlite", "keep current")
            releases = [{
                "id": 101,
                "tag_name": "wordstat-REGISTRY-race",
                "created_at": "2026-06-01T00:00:00Z",
                "draft": False, "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-race"}]
            original = {
                "release_id": 101, "tag_name": "wordstat-REGISTRY-race",
                "object_sha": "a" * 40, "object_type": "commit",
            }
            moved = {**original, "object_sha": "b" * 40}
            self._identity_mock.side_effect = [original, moved]
            with patch.object(
                store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
            ), patch.object(store, "download_partition", return_value=remote):
                with self.assertRaisesRegex(RuntimeError, "identity changed"):
                    store.restore_latest_registry("owner/repo", destination)
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep current",
                )

    def test_restore_preserves_current_database_when_git_tag_object_type_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "new snapshot")
            destination = self.make_db(root / "registry.sqlite", "keep current")
            releases = [{
                "id": 202,
                "tag_name": "wordstat-REGISTRY-type-race",
                "created_at": "2026-06-01T00:00:00Z",
                "draft": False, "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-type-race"}]
            original = {
                "release_id": 202, "tag_name": "wordstat-REGISTRY-type-race",
                "object_sha": "d" * 40, "object_type": "tag",
            }
            changed = {**original, "object_type": "commit"}
            self._identity_mock.side_effect = [original, changed]
            with patch.object(
                store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
            ), patch.object(store, "download_partition", return_value=remote):
                with self.assertRaisesRegex(RuntimeError, "identity changed"):
                    store.restore_latest_registry("owner/repo", destination)
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep current",
                )

    def test_restore_preserves_current_database_when_snapshot_tag_is_deleted(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "new snapshot")
            destination = self.make_db(root / "registry.sqlite", "keep current")
            releases = [{
                "id": 203,
                "tag_name": "wordstat-REGISTRY-deleted",
                "created_at": "2026-06-01T00:00:00Z",
                "draft": False, "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-deleted"}]
            original = {
                "release_id": 203, "tag_name": "wordstat-REGISTRY-deleted",
                "object_sha": "e" * 40, "object_type": "commit",
            }
            self._identity_mock.side_effect = [
                original, subprocess.CalledProcessError(1, ["gh"], stderr="reference not found")
            ]
            with patch.object(
                store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
            ), patch.object(store, "download_partition", return_value=remote):
                with self.assertRaises(subprocess.CalledProcessError):
                    store.restore_latest_registry("owner/repo", destination)
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep current",
                )

    def test_restore_rechecks_identity_immediately_before_atomic_replace(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "new snapshot")
            destination = self.make_db(root / "registry.sqlite", "keep current")
            releases = [{
                "id": 204,
                "tag_name": "wordstat-REGISTRY-last-check",
                "created_at": "2026-06-01T00:00:00Z",
                "draft": False, "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-last-check"}]
            original = {
                "release_id": 204, "tag_name": "wordstat-REGISTRY-last-check",
                "object_sha": "f" * 40, "object_type": "commit",
            }
            changed = {**original, "object_sha": "0" * 40}
            self._identity_mock.side_effect = [original, original, original, changed]
            assets = [
                {"name": "seo_pipeline.sqlite"},
                {"name": "seo_pipeline.sqlite.manifest.json"},
                {"name": "registry-snapshot.commit.json"},
            ]
            with patch.object(
                store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
            ), patch.object(store, "download_partition", return_value=remote), patch.object(
                store, "_snapshot_release_state", return_value={"assets": assets}
            ), patch.object(store, "_verify_snapshot_commit_marker"):
                with self.assertRaisesRegex(RuntimeError, "identity changed"):
                    store.restore_latest_registry("owner/repo", destination)
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep current",
                )

    def test_restore_keeps_current_database_when_atomic_swap_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "new snapshot")
            destination = self.make_db(root / "registry.sqlite", "keep current")
            releases = [{
                "id": 205,
                "tag_name": "wordstat-REGISTRY-swap-failure",
                "created_at": "2026-06-01T00:00:00Z",
                "draft": False, "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-swap-failure"}]
            original = {
                "release_id": 205, "tag_name": "wordstat-REGISTRY-swap-failure",
                "object_sha": "d" * 40, "object_type": "commit",
            }
            self._identity_mock.side_effect = [original, original, original, original]
            assets = [
                {"name": "seo_pipeline.sqlite"},
                {"name": "seo_pipeline.sqlite.manifest.json"},
                {"name": "registry-snapshot.commit.json"},
            ]
            with patch.object(
                store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
            ), patch.object(store, "download_partition", return_value=remote), patch.object(
                store, "_snapshot_release_state", return_value={"assets": assets}
            ), patch.object(store, "_verify_snapshot_commit_marker"), patch.object(
                store.os, "replace", side_effect=OSError("simulated atomic swap interruption")
            ):
                with self.assertRaisesRegex(OSError, "atomic swap interruption"):
                    store.restore_latest_registry("owner/repo", destination)
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep current",
                )
            self.assertEqual(list(root.glob(".registry.sqlite.*.restore")), [])

    def test_restore_keeps_current_database_when_atomic_swap_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "new snapshot")
            destination = self.make_db(root / "registry.sqlite", "keep current")
            releases = [{
                "id": 205,
                "tag_name": "wordstat-REGISTRY-swap-failure",
                "created_at": "2026-06-01T00:00:00Z",
                "draft": False, "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-swap-failure"}]
            original = {
                "release_id": 205, "tag_name": "wordstat-REGISTRY-swap-failure",
                "object_sha": "d" * 40, "object_type": "commit",
            }
            self._identity_mock.side_effect = [original, original, original, original]
            assets = [
                {"name": "seo_pipeline.sqlite"},
                {"name": "seo_pipeline.sqlite.manifest.json"},
                {"name": "registry-snapshot.commit.json"},
            ]
            with patch.object(
                store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
            ), patch.object(store, "download_partition", return_value=remote), patch.object(
                store, "_snapshot_release_state", return_value={"assets": assets}
            ), patch.object(store, "_verify_snapshot_commit_marker"), patch.object(
                store.os, "replace", side_effect=OSError("simulated atomic swap interruption")
            ):
                with self.assertRaisesRegex(OSError, "atomic swap interruption"):
                    store.restore_latest_registry("owner/repo", destination)
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep current",
                )
            self.assertEqual(list(root.glob(".registry.sqlite.*.restore")), [])

    def test_restore_preserves_current_database_when_release_is_recreated(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "new snapshot")
            destination = self.make_db(root / "registry.sqlite", "keep current")
            releases = [{
                "id": 201,
                "tag_name": "wordstat-REGISTRY-recreated",
                "created_at": "2026-06-01T00:00:00Z",
                "draft": False, "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-recreated"}]
            original = {
                "release_id": 201, "tag_name": "wordstat-REGISTRY-recreated",
                "object_sha": "c" * 40, "object_type": "tag",
            }
            recreated = {**original, "release_id": 202}
            self._identity_mock.side_effect = [original, recreated]
            with patch.object(
                store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
            ), patch.object(store, "download_partition", return_value=remote):
                with self.assertRaisesRegex(RuntimeError, "identity changed"):
                    store.restore_latest_registry("owner/repo", destination)
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep current",
                )

    def test_restore_propagates_release_listing_auth_or_transport_failure(self):
        failure = subprocess.CalledProcessError(1, ["gh"], stderr="HTTP 403: Forbidden")
        with patch.object(store, "_run", side_effect=failure):
            with self.assertRaises(subprocess.CalledProcessError):
                store.restore_latest_registry("owner/repo", "/tmp/unused-registry.sqlite")

    def test_restore_selects_newest_non_draft_registry_snapshot_and_verifies_it(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "newest")
            destination = self.make_db(root / "registry.sqlite", "old")
            releases = [
                {"id": 1, "tag_name": "wordstat-REGISTRY-run-old", "created_at": "2026-01-01T00:00:00Z",
                 "draft": False, "prerelease": False, "assets": [{"name": "seo_pipeline.sqlite"}, {"name": "seo_pipeline.sqlite.manifest.json"}, {"name": "registry-snapshot.commit.json"}],},
                {"id": 2, "tag_name": "wordstat-REGISTRY-run-new", "created_at": "2026-02-01T00:00:00Z",
                 "draft": False, "prerelease": False, "assets": [{"name": "seo_pipeline.sqlite"}, {"name": "seo_pipeline.sqlite.manifest.json"}, {"name": "registry-snapshot.commit.json"}],},
                {"id": 3, "tag_name": "wordstat-REGISTRY-run-draft", "created_at": "2026-03-01T00:00:00Z",
                 "draft": True, "prerelease": False},
                {"id": 4, "tag_name": "wordstat-TASK-task-1", "created_at": "2026-04-01T00:00:00Z",
                 "draft": False, "prerelease": False},
            ]
            refs = [
                {"ref": "refs/tags/wordstat-REGISTRY-run-old"},
                {"ref": "refs/tags/wordstat-REGISTRY-run-new"},
            ]
            with patch.object(store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]), patch.object(
                store, "download_partition", return_value=remote
            ) as download, patch.object(store, "_verify_snapshot_commit_marker"), patch.object(
                store, "_snapshot_release_state",
                return_value={"assets": [{"name": "seo_pipeline.sqlite"}, {"name": "seo_pipeline.sqlite.manifest.json"}, {"name": "registry-snapshot.commit.json"}]},
            ):
                result = store.restore_latest_registry("owner/repo", destination)
            download.assert_called_once()
            self.assertEqual(download.call_args.args[1], "REGISTRY-run-new")
            self.assertEqual(result["snapshot_id"], "run-new")
            with sqlite3.connect(destination) as connection:
                self.assertEqual(connection.execute("SELECT value FROM sample").fetchone()[0], "newest")

    def test_restore_scans_all_paginated_release_pages_beyond_cli_limit(self):
        older = [{
            "id": index + 1,
            "tag_name": f"wordstat-REGISTRY-run-{index}",
            "created_at": f"2026-01-{(index % 28) + 1:02d}T00:00:00Z",
            "draft": False,
            "prerelease": False,
            "assets": [{"name": "seo_pipeline.sqlite"}, {"name": "seo_pipeline.sqlite.manifest.json"}, {"name": "registry-snapshot.commit.json"}],
        } for index in range(1000)]
        newest = [{
            "id": 1001,
            "tag_name": "wordstat-REGISTRY-run-newest",
            "created_at": "2026-12-19T00:00:00Z",
            "draft": False,
            "prerelease": False,
            "assets": [{"name": "seo_pipeline.sqlite"}, {"name": "seo_pipeline.sqlite.manifest.json"}, {"name": "registry-snapshot.commit.json"}],
        }]
        refs = [{"ref": f"refs/tags/{item['tag_name']}"} for item in older + newest]
        with patch.object(store, "_run", side_effect=[json.dumps([older, newest]), json.dumps(refs)]), patch.object(
            store, "download_partition", return_value=self.make_db(Path(tempfile.mkdtemp()) / "remote.sqlite")
        ) as download, patch.object(store, "_verify_snapshot_commit_marker"), patch.object(
                store, "_snapshot_release_state",
                return_value={"assets": [{"name": "seo_pipeline.sqlite"}, {"name": "seo_pipeline.sqlite.manifest.json"}, {"name": "registry-snapshot.commit.json"}]},
            ):
            result = store.restore_latest_registry("owner/repo", "/tmp/unused-registry.sqlite")
        self.assertEqual(result["snapshot_id"], "run-newest")
        download.assert_called_once_with(
            "owner/repo", "REGISTRY-run-newest", download.call_args.args[2],
            runner=subprocess.run, allow_additional_assets=True,
        )

    def test_upload_uses_consistent_sqlite_snapshot_and_registry_namespace(self):
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(Path(directory) / "registry.sqlite", "persist-me")
            captured = {}
            def fake_upload(repo, run_id, snapshot_path, runner=None, *, allowed_additional_assets=None):
                captured["run_id"] = run_id
                with sqlite3.connect(snapshot_path) as connection:
                    captured["integrity"] = connection.execute("PRAGMA integrity_check").fetchone()[0]
                    captured["value"] = connection.execute("SELECT value FROM sample").fetchone()[0]
                return {
                    "run_id": run_id, "file": snapshot_path.name,
                    "size_bytes": snapshot_path.stat().st_size, "sha256": "verified",
                }
            with patch.object(store, "restore_latest_registry", return_value=None), patch.object(
                store, "upload_partition", side_effect=fake_upload
            ), patch.object(store, "_publish_registry_snapshot_commit_marker") as commit_marker:
                result = store.upload_registry_snapshot("owner/repo", "run-123-1", database)
            self.assertEqual(result["run_id"], "REGISTRY-run-123-1")
            self.assertTrue(result["commit_marker_verified"])
            commit_marker.assert_called_once()
            self.assertEqual(captured, {
                "run_id": "REGISTRY-run-123-1",
                "integrity": "ok",
                "value": "persist-me",
            })

    def test_upload_rejects_stale_parent_before_creating_release(self):
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(Path(directory) / "registry.sqlite", "stale")
            latest = {"snapshot_id": "newer-head"}
            with patch.object(store, "restore_latest_registry", return_value=latest), patch.object(
                store, "upload_partition"
            ) as upload:
                with self.assertRaisesRegex(RuntimeError, "parent is stale"):
                    store.upload_registry_snapshot(
                        "owner/repo", "stale-writer", database,
                        expected_parent_snapshot_id="older-parent",
                    )
            upload.assert_not_called()

    def test_upload_accepts_current_parent_and_bootstrap_parent(self):
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(Path(directory) / "registry.sqlite", "current")
            manifest = {
                "run_id": "REGISTRY-child", "file": "seo_pipeline.sqlite",
                "size_bytes": database.stat().st_size, "sha256": "verified",
            }
            with patch.object(
                store, "restore_latest_registry", return_value={"snapshot_id": "parent"}
            ), patch.object(store, "_verify_registry_snapshot_descends_from_parent"), patch.object(
                store, "create_consistent_snapshot", return_value=database
            ), patch.object(store, "upload_partition", return_value=manifest), patch.object(
                store, "_publish_registry_snapshot_commit_marker"
            ):
                result = store.upload_registry_snapshot(
                    "owner/repo", "child", database,
                    expected_parent_snapshot_id="parent",
                )
            self.assertTrue(result["commit_marker_verified"])

    def test_upload_rejects_bootstrap_claim_when_registry_already_exists(self):
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(Path(directory) / "registry.sqlite", "stale bootstrap")
            with patch.object(
                store, "restore_latest_registry", return_value={"snapshot_id": "already-published"}
            ), patch.object(store, "upload_partition") as upload:
                with self.assertRaisesRegex(RuntimeError, "parent is stale"):
                    store.upload_registry_snapshot("owner/repo", "new", database)
            upload.assert_not_called()

    def test_parent_snapshot_guard_preserves_api_reservations_but_allows_outcome_update(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            parent = self.make_db(root / "parent.sqlite", "parent")
            candidate = self.make_db(root / "candidate.sqlite", "candidate")
            schema = (
                "CREATE TABLE api_request_log("
                "request_id TEXT PRIMARY KEY, service TEXT, requested_at REAL, "
                "outcome TEXT, http_status INTEGER, error_summary TEXT)"
            )
            with sqlite3.connect(parent) as connection:
                connection.execute(schema)
                connection.execute(
                    "INSERT INTO api_request_log VALUES "
                    "('request-1', 'yandex_wordstat', 100.0, NULL, NULL, NULL)"
                )
            with sqlite3.connect(candidate) as connection:
                connection.execute(schema)
                connection.execute(
                    "INSERT INTO api_request_log VALUES "
                    "('request-1', 'yandex_wordstat', 100.0, 'succeeded', 200, NULL)"
                )
            self._parent_guard(parent, candidate)

    def test_parent_snapshot_guard_rejects_lost_api_rate_limit_reservation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            parent = self.make_db(root / "parent.sqlite", "parent")
            candidate = self.make_db(root / "candidate.sqlite", "candidate")
            schema = (
                "CREATE TABLE api_request_log("
                "request_id TEXT PRIMARY KEY, service TEXT, requested_at REAL, "
                "outcome TEXT, http_status INTEGER, error_summary TEXT)"
            )
            for database in (parent, candidate):
                with sqlite3.connect(database) as connection:
                    connection.execute(schema)
            with sqlite3.connect(parent) as connection:
                connection.execute(
                    "INSERT INTO api_request_log(request_id, service, requested_at) "
                    "VALUES ('request-1', 'yandex_wordstat', 100.0)"
                )
            with self.assertRaisesRegex(RuntimeError, "lost or rewrote an API request reservation"):
                self._parent_guard(parent, candidate)

    def test_parent_snapshot_guard_rejects_deleted_append_only_keyword(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            parent = self.make_db(root / "parent.sqlite", "parent")
            candidate = self.make_db(root / "candidate.sqlite", "candidate")
            for database, rows in ((parent, [("kw-1", "example")]), (candidate, [])):
                with sqlite3.connect(database) as connection:
                    connection.execute(
                        "CREATE TABLE keywords(keyword_id TEXT PRIMARY KEY, normalized_query TEXT)"
                    )
                    connection.executemany("INSERT INTO keywords VALUES (?, ?)", rows)
            with self.assertRaisesRegex(RuntimeError, "lost or rewrote parent rows: keywords"):
                self._parent_guard(parent, candidate)

    def test_parent_snapshot_guard_allows_task_status_change_but_preserves_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            parent = self.make_db(root / "parent.sqlite", "parent")
            candidate = self.make_db(root / "candidate.sqlite", "candidate")
            schema = (
                "CREATE TABLE semantic_expansion_tasks("
                "task_id TEXT PRIMARY KEY, keyword_id TEXT, region_id TEXT, status TEXT)"
            )
            for database, status in ((parent, "pending"), (candidate, "collected")):
                with sqlite3.connect(database) as connection:
                    connection.execute(schema)
                    connection.execute(
                        "INSERT INTO semantic_expansion_tasks VALUES (?, ?, ?, ?)",
                        ("task-1", "kw-1", "225", status),
                    )
            self._parent_guard(parent, candidate)

    def test_upload_rejects_parent_advanced_by_competing_publisher_before_marker(self):
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(Path(directory) / "registry.sqlite", "candidate")
            manifest = {
                "run_id": "REGISTRY-child", "file": "seo_pipeline.sqlite",
                "size_bytes": database.stat().st_size, "sha256": "verified",
            }
            with patch.object(
                store, "restore_latest_registry",
                side_effect=[
                    {"snapshot_id": "parent"},
                    {"snapshot_id": "other-writer"},
                ],
            ), patch.object(
                store, "create_consistent_snapshot", return_value=database
            ), patch.object(
                store, "upload_partition", return_value=manifest
            ), patch.object(
                store, "_publish_registry_snapshot_commit_marker"
            ) as marker:
                with self.assertRaisesRegex(RuntimeError, "parent changed during publication"):
                    store.upload_registry_snapshot(
                        "owner/repo", "child", database,
                        expected_parent_snapshot_id="parent",
                    )
            marker.assert_not_called()

    def test_parent_snapshot_guard_rejects_task_attempt_counter_regression(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            parent = self.make_db(root / "parent.sqlite", "parent")
            candidate = self.make_db(root / "candidate.sqlite", "candidate")
            schema = (
                "CREATE TABLE semantic_expansion_tasks("
                "task_id TEXT PRIMARY KEY, keyword_id TEXT, region_id TEXT, "
                "attempts INTEGER, status TEXT)"
            )
            for database, attempts in ((parent, 3), (candidate, 2)):
                with sqlite3.connect(database) as connection:
                    connection.execute(schema)
                    connection.execute(
                        "INSERT INTO semantic_expansion_tasks VALUES (?, ?, ?, ?, ?)",
                        ("task-1", "kw-1", "225", attempts, "pending"),
                    )
            with self.assertRaisesRegex(RuntimeError, "regressed task attempts"):
                self._parent_guard(parent, candidate)

    def test_upload_blocks_when_candidate_has_unapplied_durable_queue_history(self):
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(Path(directory) / "registry.sqlite", "lagging")
            self._publish_guard_mock.side_effect = RuntimeError(
                "registry snapshot publication blocked: queue replay is required"
            )
            with patch.object(store, "restore_latest_registry", return_value={"snapshot_id": "parent"}), patch.object(
                store, "upload_partition"
            ) as upload:
                with self.assertRaisesRegex(RuntimeError, "queue replay is required"):
                    store.upload_registry_snapshot(
                        "owner/repo", "child", database,
                        expected_parent_snapshot_id="parent",
                    )
            upload.assert_not_called()

    def test_publish_guard_is_checked_after_parent_validation_and_before_upload(self):
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(Path(directory) / "registry.sqlite", "candidate")
            with patch.object(store, "restore_latest_registry", return_value={"snapshot_id": "parent"}), patch.object(
                store, "create_consistent_snapshot", return_value=database
            ), patch.object(store, "upload_partition", return_value={
                "run_id": "REGISTRY-child", "file": "seo_pipeline.sqlite",
                "size_bytes": database.stat().st_size, "sha256": "verified",
            }), patch.object(store, "_publish_registry_snapshot_commit_marker"):
                store.upload_registry_snapshot(
                    "owner/repo", "child", database,
                    expected_parent_snapshot_id="parent",
                )
            self._publish_guard_mock.assert_called_once_with(
                "owner/repo", database, store.subprocess.run
            )

    def test_commit_marker_is_not_written_when_base_asset_verification_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(Path(directory) / "registry.sqlite", "not-committed")
            with patch.object(
                store, "upload_partition",
                side_effect=RuntimeError("base asset read-back failed"),
            ), patch.object(store, "restore_latest_registry", return_value=None), patch.object(
                store, "_publish_registry_snapshot_commit_marker"
            ) as marker:
                with self.assertRaisesRegex(RuntimeError, "base asset read-back failed"):
                    store.upload_registry_snapshot("owner/repo", "unverified", database)
            marker.assert_not_called()

    def test_restore_rejects_corrupt_sqlite_without_replacing_current_database(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            corrupt = root / "corrupt.sqlite"
            corrupt.write_bytes(b"not a sqlite database")
            destination = self.make_db(root / "registry.sqlite", "keep-current")
            releases = [{
                "id": 9,
                "tag_name": "wordstat-REGISTRY-bad",
                "created_at": "2026-05-01T00:00:00Z",
                "draft": False,
                "prerelease": False,
                "assets": [{"name": "seo_pipeline.sqlite"}, {"name": "seo_pipeline.sqlite.manifest.json"}, {"name": "registry-snapshot.commit.json"}],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-bad"}]
            with patch.object(store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]), patch.object(
                store, "download_partition", return_value=corrupt
            ):
                with self.assertRaises(sqlite3.DatabaseError):
                    store.restore_latest_registry("owner/repo", destination)
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep-current",
                )

    def test_restore_refuses_to_replace_database_with_wal_sidecar(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            destination = self.make_db(root / "registry.sqlite", "current")
            Path(str(destination) + "-wal").write_bytes(b"active")
            releases = [{
                "id": 10,
                "tag_name": "wordstat-REGISTRY-new",
                "created_at": "2026-06-01T00:00:00Z",
                "draft": False,
                "prerelease": False,
                "assets": [{"name": "seo_pipeline.sqlite"}, {"name": "seo_pipeline.sqlite.manifest.json"}, {"name": "registry-snapshot.commit.json"}],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-new"}]
            with patch.object(store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]):
                with self.assertRaisesRegex(RuntimeError, "WAL/SHM"):
                    store.restore_latest_registry("owner/repo", destination)



    def test_restore_rechecks_sidecars_created_during_remote_verification(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "new snapshot")
            destination = self.make_db(root / "registry.sqlite", "keep current")
            releases = [{
                "id": 10,
                "tag_name": "wordstat-REGISTRY-new",
                "created_at": "2026-06-01T00:00:00Z",
                "draft": False,
                "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-new"}]
            sidecar = Path(str(destination) + "-wal")
            verification_calls = []

            def create_sidecar_on_final_check(*args, **kwargs):
                verification_calls.append(True)
                if len(verification_calls) == 3:
                    sidecar.write_bytes(b"appeared during restore")

            with patch.object(
                store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
            ), patch.object(store, "download_partition", return_value=remote), patch.object(
                store, "_snapshot_release_state",
                return_value={"assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ]},
            ), patch.object(store, "_verify_snapshot_commit_marker"), patch.object(
                store, "_verify_snapshot_identity", side_effect=create_sidecar_on_final_check
            ):
                with self.assertRaisesRegex(RuntimeError, "WAL/SHM/JOURNAL"):
                    store.restore_latest_registry("owner/repo", destination)

            self.assertEqual(len(verification_calls), 3)
            self.assertTrue(sidecar.is_file())
            sidecar.unlink()
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep current",
                )


    def test_registry_tag_without_release_fails_closed_instead_of_bootstrap(self):
        refs = [{"ref": "refs/tags/wordstat-REGISTRY-deleted"}]
        with patch.object(store, "_run", side_effect=["[]", json.dumps(refs)]):
            with self.assertRaisesRegex(RuntimeError, "release/tag mismatch"):
                store.restore_latest_registry("owner/repo", "/tmp/unused-registry.sqlite")


    def test_end_to_end_registry_snapshot_release_upload_and_restore(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = self.make_db(root / "source.sqlite", "release-backed")
            destination = self.make_db(root / "destination.sqlite", "bootstrap")
            gh = FakeGh()
            self._identity_patch.stop()
            uploaded = store.upload_registry_snapshot(
                "owner/repo", "run-101-1", source, runner=gh
            )
            retried = store.upload_registry_snapshot(
                "owner/repo", "run-101-1", source, runner=gh
            )
            restored = store.restore_latest_registry(
                "owner/repo", destination, runner=gh
            )
            self.assertEqual(uploaded["run_id"], "REGISTRY-run-101-1")
            self.assertTrue(retried["commit_marker_verified"])
            self.assertEqual(restored["snapshot_id"], "run-101-1")
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "release-backed",
                )
                self.assertEqual(
                    connection.execute("PRAGMA integrity_check").fetchone()[0],
                    "ok",
                )

    def test_restore_accepts_legacy_two_asset_snapshot_after_full_verification(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = self.make_db(root / "seo_pipeline.sqlite", "legacy-snapshot")
            destination = self.make_db(root / "destination.sqlite", "bootstrap")
            gh = FakeGh()
            store.upload_partition(
                "owner/repo", "REGISTRY-legacy", source, runner=gh
            )
            tag = "wordstat-REGISTRY-legacy"
            identity = {
                "release_id": gh.release_ids[tag],
                "tag_name": tag,
                "object_sha": gh.tag_objects[tag]["sha"],
                "object_type": gh.tag_objects[tag]["type"],
            }
            with patch.object(store, "_snapshot_identity", return_value=identity):
                result = store.restore_latest_registry(
                    "owner/repo", destination, runner=gh
                )
            self.assertEqual(result["snapshot_id"], "legacy")
            self.assertEqual(result["checkpoint_status"], "legacy_unbound")
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "legacy-snapshot",
                )

    def test_upload_resumes_partial_release_then_writes_commit_marker(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = self.make_db(root / "registry.sqlite", "resume-me")
            gh = FakeGh()
            crashed = {"done": False}

            def crash_after_first_asset(args, check, capture_output, text):
                result = gh(args, check, capture_output, text)
                if args[1:3] == ["release", "upload"] and not crashed["done"]:
                    crashed["done"] = True
                    raise subprocess.CalledProcessError(1, args, stderr="simulated runner stop")
                return result

            with self.assertRaises(subprocess.CalledProcessError):
                store.upload_registry_snapshot(
                    "owner/repo", "resume-1", database, runner=crash_after_first_asset
                )
            tag = "wordstat-REGISTRY-resume-1"
            self.assertEqual(len(gh.releases[tag]), 1)

            result = store.upload_registry_snapshot(
                "owner/repo", "resume-1", database, runner=gh
            )
            self.assertTrue(result["commit_marker_verified"])
            self.assertEqual(
                set(gh.releases[tag]),
                {
                    "seo_pipeline.sqlite",
                    "seo_pipeline.sqlite.manifest.json",
                    "registry-snapshot.commit.json",
                },
            )

    def test_retry_verifies_commit_marker_uploaded_before_writer_crash(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = self.make_db(root / "registry.sqlite", "marker-retry")
            gh = FakeGh()
            crashed = {"done": False}

            def crash_after_marker_upload(args, check, capture_output, text):
                result = gh(args, check, capture_output, text)
                if (args[1:3] == ["release", "upload"] and not crashed["done"]
                        and Path(args[4]).name == "registry-snapshot.commit.json"):
                    crashed["done"] = True
                    raise subprocess.CalledProcessError(1, args, stderr="simulated post-upload crash")
                return result

            with self.assertRaises(subprocess.CalledProcessError):
                store.upload_registry_snapshot(
                    "owner/repo", "marker-retry", database, runner=crash_after_marker_upload
                )
            tag = "wordstat-REGISTRY-marker-retry"
            self.assertIn("registry-snapshot.commit.json", gh.releases[tag])

            result = store.upload_registry_snapshot(
                "owner/repo", "marker-retry", database, runner=gh
            )
            self.assertTrue(result["commit_marker_verified"])
            self.assertEqual(len(gh.releases[tag]), 3)

    def test_corrupt_commit_marker_never_replaces_current_registry(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = self.make_db(root / "source.sqlite", "remote-value")
            destination = self.make_db(root / "registry.sqlite", "keep-current")
            gh = FakeGh()
            store.upload_registry_snapshot("owner/repo", "corrupt-marker", source, runner=gh)
            tag = "wordstat-REGISTRY-corrupt-marker"
            gh.releases[tag]["registry-snapshot.commit.json"] = b'{"sha256":"tampered"}'

            with self.assertRaisesRegex(RuntimeError, "commit marker"):
                store.restore_latest_registry("owner/repo", destination, runner=gh)
            with sqlite3.connect(destination) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "keep-current",
                )

    def test_restore_skips_newer_release_with_incomplete_asset_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "committed-old")
            committed_assets = [
                {"name": "seo_pipeline.sqlite"},
                {"name": "seo_pipeline.sqlite.manifest.json"},
                {"name": "registry-snapshot.commit.json"},
            ]
            incomplete_assets = [
                {"name": "seo_pipeline.sqlite"},
            ]
            releases = [
                {"id": 5, "tag_name": "wordstat-REGISTRY-committed", "created_at": "2026-02-01T00:00:00Z",
                 "draft": False, "prerelease": False, "assets": committed_assets},
                {"id": 6, "tag_name": "wordstat-REGISTRY-interrupted", "created_at": "2026-03-01T00:00:00Z",
                 "draft": False, "prerelease": False, "assets": incomplete_assets},
            ]
            refs = [
                {"ref": "refs/tags/wordstat-REGISTRY-committed"},
                {"ref": "refs/tags/wordstat-REGISTRY-interrupted"},
            ]
            with patch.object(store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]), patch.object(
                store, "download_partition", return_value=remote
            ) as download, patch.object(store, "_verify_snapshot_commit_marker"), patch.object(
                store, "_snapshot_release_state",
                return_value={"assets": [{"name": "seo_pipeline.sqlite"}, {"name": "seo_pipeline.sqlite.manifest.json"}, {"name": "registry-snapshot.commit.json"}]},
            ):
                result = store.restore_latest_registry("owner/repo", root / "registry.sqlite")
            self.assertEqual(result["snapshot_id"], "committed")
            self.assertEqual(download.call_args.args[1], "REGISTRY-committed")

    def test_competing_commit_marker_with_different_snapshot_payload_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = self.make_db(root / "registry.sqlite", "writer-a")
            gh = FakeGh()
            store.upload_partition(
                "owner/repo", "REGISTRY-race-marker", 
                store.create_consistent_snapshot(database, root / "seo_pipeline.sqlite"),
                runner=gh, allowed_additional_assets={store._SNAPSHOT_COMMIT_MARKER},
            )

            # Simulate another publisher winning the no-clobber marker upload
            # with a different payload after our initial inventory read.
            def competing_marker(args, check, capture_output, text):
                if args[1:3] == ["release", "upload"] and Path(args[4]).name == store._SNAPSHOT_COMMIT_MARKER:
                    gh.releases["wordstat-REGISTRY-race-marker"][store._SNAPSHOT_COMMIT_MARKER] = b'{"sha256":"other-writer"}'
                    raise subprocess.CalledProcessError(1, args, stderr="asset already exists")
                return gh(args, check, capture_output, text)

            manifest = {
                "run_id": "REGISTRY-race-marker",
                "file": "seo_pipeline.sqlite",
                "size_bytes": (root / "seo_pipeline.sqlite").stat().st_size,
                "sha256": store._sha256_file(root / "seo_pipeline.sqlite"),
            }
            with self.assertRaises(subprocess.CalledProcessError):
                store._publish_registry_snapshot_commit_marker(
                    "owner/repo", "race-marker", manifest, competing_marker, root
                )

    def test_unexpected_asset_added_during_marker_publication_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = self.make_db(root / "registry.sqlite", "writer-a")
            gh = FakeGh()
            snapshot = store.create_consistent_snapshot(database, root / "seo_pipeline.sqlite")
            manifest = store.upload_partition(
                "owner/repo", "REGISTRY-race-inventory", snapshot, runner=gh,
                allowed_additional_assets={store._SNAPSHOT_COMMIT_MARKER},
            )

            def inject_unexpected_asset(args, check, capture_output, text):
                result = gh(args, check, capture_output, text)
                if args[1:3] == ["release", "upload"] and Path(args[4]).name == store._SNAPSHOT_COMMIT_MARKER:
                    gh.releases["wordstat-REGISTRY-race-inventory"]["unexpected.bin"] = b"unexpected"
                return result

            with self.assertRaisesRegex(RuntimeError, "not fully committed"):
                store._publish_registry_snapshot_commit_marker(
                    "owner/repo", "race-inventory", manifest, inject_unexpected_asset, root
                )


    def test_marker_publication_rechecks_remote_base_bytes_after_commit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = self.make_db(root / "registry.sqlite", "writer-a")
            gh = FakeGh()
            snapshot = store.create_consistent_snapshot(
                database, root / "seo_pipeline.sqlite"
            )
            manifest = store.upload_partition(
                "owner/repo", "REGISTRY-post-marker-reread", snapshot,
                runner=gh, allowed_additional_assets={store._SNAPSHOT_COMMIT_MARKER},
            )

            def mutate_base_after_marker(args, check, capture_output, text):
                result = gh(args, check, capture_output, text)
                if (args[1:3] == ["release", "upload"]
                        and Path(args[4]).name == store._SNAPSHOT_COMMIT_MARKER):
                    gh.releases["wordstat-REGISTRY-post-marker-reread"][
                        "seo_pipeline.sqlite"
                    ] = b"mutated-after-base-upload"
                return result

            with self.assertRaisesRegex(RuntimeError, "manifest|checksum|SHA-256"):
                store._publish_registry_snapshot_commit_marker(
                    "owner/repo", "post-marker-reread", manifest,
                    mutate_base_after_marker, root,
                )

    def test_snapshot_release_state_rejects_malformed_or_duplicate_asset_inventory(self):
        malformed = [
            {"assets": [{"name": "seo_pipeline.sqlite"}, {"id": 2}]},
            {"assets": [{"name": "seo_pipeline.sqlite"}, {"name": "seo_pipeline.sqlite"}]},
            {"assets": [{"name": ""}]},
        ]
        for state in malformed:
            with self.subTest(state=state), patch.object(
                store, "_run", return_value=json.dumps(state)
            ):
                with self.assertRaisesRegex(RuntimeError, "asset names|asset inventory"):
                    store._snapshot_release_state("owner/repo", "wordstat-REGISTRY-x", lambda *args, **kwargs: None)

    def test_restore_uses_release_id_to_break_created_at_timestamp_ties(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = self.make_db(root / "remote.sqlite", "newer-release")
            destination = self.make_db(root / "registry.sqlite", "old-local")
            assets = [
                {"name": "seo_pipeline.sqlite"},
                {"name": "seo_pipeline.sqlite.manifest.json"},
                {"name": "registry-snapshot.commit.json"},
            ]
            releases = [
                {"id": 900, "tag_name": "wordstat-REGISTRY-z-older",
                 "created_at": "2026-12-20T12:00:00Z", "draft": False,
                 "prerelease": False, "assets": assets},
                {"id": 901, "tag_name": "wordstat-REGISTRY-a-newer",
                 "created_at": "2026-12-20T12:00:00Z", "draft": False,
                 "prerelease": False, "assets": assets},
            ]
            refs = [
                {"ref": "refs/tags/wordstat-REGISTRY-z-older"},
                {"ref": "refs/tags/wordstat-REGISTRY-a-newer"},
            ]
            with patch.object(store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]), patch.object(
                store, "download_partition", return_value=remote
            ) as download, patch.object(store, "_verify_snapshot_commit_marker"), patch.object(
                store, "_snapshot_release_state",
                return_value={"assets": assets},
            ):
                result = store.restore_latest_registry("owner/repo", destination)
            self.assertEqual(result["snapshot_id"], "a-newer")
            self.assertEqual(download.call_args.args[1], "REGISTRY-a-newer")

    def test_restore_fails_closed_when_committed_newest_snapshot_has_unuploaded_asset(self):
        releases = [
            {
                "id": 11,
                "tag_name": "wordstat-REGISTRY-older",
                "created_at": "2026-01-01T00:00:00Z",
                "draft": False,
                "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite", "state": "uploaded"},
                    {"name": "seo_pipeline.sqlite.manifest.json", "state": "uploaded"},
                    {"name": "registry-snapshot.commit.json", "state": "uploaded"},
                ],
            },
            {
                "id": 12,
                "tag_name": "wordstat-REGISTRY-newer",
                "created_at": "2026-02-01T00:00:00Z",
                "draft": False,
                "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite", "state": "uploaded"},
                    {"name": "seo_pipeline.sqlite.manifest.json", "state": "starter"},
                    {"name": "registry-snapshot.commit.json", "state": "uploaded"},
                ],
            },
        ]
        refs = [
            {"ref": "refs/tags/wordstat-REGISTRY-older"},
            {"ref": "refs/tags/wordstat-REGISTRY-newer"},
        ]
        with patch.object(
            store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
        ), patch.object(store, "download_partition") as download:
            with self.assertRaisesRegex(RuntimeError, "Committed registry Release"):
                store.restore_latest_registry("owner/repo", "/tmp/unused-registry.sqlite")
        download.assert_not_called()

    def test_restore_fails_closed_when_committed_snapshot_inventory_is_missing_an_asset(self):
        releases = [
            {
                "id": 13,
                "tag_name": "wordstat-REGISTRY-older",
                "created_at": "2026-01-01T00:00:00Z",
                "draft": False,
                "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            },
            {
                "id": 14,
                "tag_name": "wordstat-REGISTRY-newer",
                "created_at": "2026-02-01T00:00:00Z",
                "draft": False,
                "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            },
        ]
        refs = [
            {"ref": "refs/tags/wordstat-REGISTRY-older"},
            {"ref": "refs/tags/wordstat-REGISTRY-newer"},
        ]
        with patch.object(
            store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
        ), patch.object(store, "download_partition") as download:
            with self.assertRaisesRegex(RuntimeError, "Committed registry Release"):
                store.restore_latest_registry("owner/repo", "/tmp/unused-registry.sqlite")
        download.assert_not_called()

    def test_restore_rejects_duplicate_release_asset_names(self):
        releases = [{
            "id": 15,
            "tag_name": "wordstat-REGISTRY-duplicate",
            "created_at": "2026-02-01T00:00:00Z",
            "draft": False,
            "prerelease": False,
            "assets": [
                {"name": "seo_pipeline.sqlite"},
                {"name": "seo_pipeline.sqlite"},
                {"name": "seo_pipeline.sqlite.manifest.json"},
                {"name": "registry-snapshot.commit.json"},
            ],
        }]
        refs = [{"ref": "refs/tags/wordstat-REGISTRY-duplicate"}]
        with patch.object(
            store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
        ):
            with self.assertRaisesRegex(RuntimeError, "duplicate asset names"):
                store.restore_latest_registry("owner/repo", "/tmp/unused-registry.sqlite")

    def test_restore_refuses_destination_database_symlink(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            actual = self.make_db(root / "actual.sqlite", "preserve")
            destination = root / "registry.sqlite"
            destination.symlink_to(actual)
            releases = [{
                "id": 10,
                "tag_name": "wordstat-REGISTRY-new",
                "created_at": "2026-06-01T00:00:00Z",
                "draft": False,
                "prerelease": False,
                "assets": [
                    {"name": "seo_pipeline.sqlite"},
                    {"name": "seo_pipeline.sqlite.manifest.json"},
                    {"name": "registry-snapshot.commit.json"},
                ],
            }]
            refs = [{"ref": "refs/tags/wordstat-REGISTRY-new"}]
            with patch.object(
                store, "_run", side_effect=[json.dumps(releases), json.dumps(refs)]
            ):
                with self.assertRaisesRegex(RuntimeError, "symlinked registry"):
                    store.restore_latest_registry("owner/repo", destination)
            with sqlite3.connect(actual) as connection:
                self.assertEqual(
                    connection.execute("SELECT value FROM sample").fetchone()[0],
                    "preserve",
                )

    def test_invalid_snapshot_id_is_rejected(self):
        with self.assertRaises(ValueError):
            store.upload_registry_snapshot("owner/repo", "../unsafe", "/missing.sqlite")



    def make_catalog_db(self, path: Path, rows=()) -> Path:
        connection = sqlite3.connect(path)
        try:
            connection.execute(
                """CREATE TABLE observation_partitions (
                    partition_id TEXT NOT NULL,
                    run_id TEXT NOT NULL,
                    file_name TEXT NOT NULL,
                    schema_version INTEGER NOT NULL,
                    row_count INTEGER NOT NULL,
                    sha256 TEXT NOT NULL,
                    storage_locator TEXT NOT NULL
                )"""
            )
            connection.executemany(
                """INSERT INTO observation_partitions
                   (partition_id, run_id, file_name, schema_version, row_count, sha256, storage_locator)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                rows,
            )
            connection.commit()
        finally:
            connection.close()
        return path

    def test_catalog_checkpoint_is_deterministic_and_binds_all_catalog_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [
                ("p-b", "run-b", "b.sqlite", 1, 7, "b" * 64, "gh://repo/b"),
                ("p-a", "run-a", "a.sqlite", 1, 3, "a" * 64, "gh://repo/a"),
            ]
            first = self.make_catalog_db(root / "first.sqlite", rows)
            second = self.make_catalog_db(root / "second.sqlite", list(reversed(rows)))
            self.assertEqual(
                store._registry_catalog_checkpoint(first),
                store._registry_catalog_checkpoint(second),
            )
            self.assertEqual(
                store._registry_catalog_checkpoint(first)["partition_count"], 2
            )

    def test_empty_catalog_is_bound_and_distinct_from_missing_catalog(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            empty = self.make_catalog_db(root / "empty.sqlite")
            legacy = self.make_db(root / "legacy.sqlite")
            checkpoint = store._registry_catalog_checkpoint(empty)
            self.assertEqual(checkpoint["partition_count"], 0)
            self.assertEqual(checkpoint["run_count"], 0)
            self.assertIsNone(store._registry_catalog_checkpoint(legacy))

    def test_catalog_checkpoint_rejects_duplicate_identity_and_invalid_digest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            duplicate = self.make_catalog_db(root / "duplicate.sqlite", [
                ("p-a", "run-a", "a.sqlite", 1, 1, "a" * 64, "gh://repo/a"),
                ("p-b", "run-a", "b.sqlite", 1, 1, "b" * 64, "gh://repo/b"),
            ])
            invalid = self.make_catalog_db(root / "invalid.sqlite", [
                ("p-a", "run-a", "a.sqlite", 1, 1, "not-a-digest", "gh://repo/a"),
            ])
            with self.assertRaisesRegex(RuntimeError, "duplicate identities"):
                store._registry_catalog_checkpoint(duplicate)
            with self.assertRaisesRegex(RuntimeError, "invalid SHA-256"):
                store._registry_catalog_checkpoint(invalid)

    def test_snapshot_marker_v2_binds_catalog_checkpoint(self):
        checkpoint = {
            "schema_version": 1, "sha256": "c" * 64,
            "partition_count": 4, "run_count": 4,
        }
        marker = store._snapshot_commit_payload(
            "snapshot-1",
            {"run_id": "REGISTRY-snapshot-1", "file": "seo_pipeline.sqlite",
             "size_bytes": 123, "sha256": "d" * 64},
            checkpoint,
        )
        self.assertEqual(marker["schema_version"], 2)
        self.assertEqual(marker["partition_checkpoint"], checkpoint)

    def test_same_snapshot_id_with_different_database_payload_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = self.make_db(root / "first.sqlite", "writer-a")
            second = self.make_db(root / "second.sqlite", "writer-b")
            gh = FakeGh()
            store.upload_registry_snapshot("owner/repo", "same-id", first, runner=gh)
            with self.assertRaisesRegex(RuntimeError, "different partition data"):
                store.upload_registry_snapshot("owner/repo", "same-id", second, runner=gh)

    def test_concurrent_release_create_conflict_fails_closed_and_retry_resumes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = self.make_db(root / "registry.sqlite", "retry-after-create-race")
            gh = FakeGh()
            raced = {"done": False}

            def lose_create_race(args, check, capture_output, text):
                if args[1:3] == ["release", "create"] and not raced["done"]:
                    raced["done"] = True
                    gh(args, check, capture_output, text)
                    raise subprocess.CalledProcessError(1, args, stderr="release already exists")
                return gh(args, check, capture_output, text)

            with self.assertRaises(subprocess.CalledProcessError) as conflict:
                store.upload_registry_snapshot("owner/repo", "create-race", database, runner=lose_create_race)
            self.assertEqual(conflict.exception.stderr, "release already exists")
            self.assertEqual(gh.releases["wordstat-REGISTRY-create-race"], {})
            result = store.upload_registry_snapshot("owner/repo", "create-race", database, runner=gh)
            self.assertTrue(result["commit_marker_verified"])
            self.assertEqual(len(gh.releases["wordstat-REGISTRY-create-race"]), 3)

    def test_different_snapshot_ids_publish_independently(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = self.make_db(root / "first.sqlite", "snapshot-one")
            second = self.make_db(root / "second.sqlite", "snapshot-two")
            gh = FakeGh()
            one = store.upload_registry_snapshot("owner/repo", "independent-one", first, runner=gh)
            two = store.upload_registry_snapshot(
                "owner/repo", "independent-two", second, runner=gh,
                expected_parent_snapshot_id="independent-one",
            )
            self.assertTrue(one["commit_marker_verified"])
            self.assertTrue(two["commit_marker_verified"])
            self.assertEqual(set(gh.releases["wordstat-REGISTRY-independent-one"]), {"seo_pipeline.sqlite", "seo_pipeline.sqlite.manifest.json", "registry-snapshot.commit.json"})
            self.assertEqual(set(gh.releases["wordstat-REGISTRY-independent-two"]), {"seo_pipeline.sqlite", "seo_pipeline.sqlite.manifest.json", "registry-snapshot.commit.json"})

if __name__ == "__main__":
    unittest.main()
