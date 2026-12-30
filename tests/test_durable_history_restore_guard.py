from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.storage.durable_history_restore_guard import (
    _discover_durable_task_ids,
    verify_registry_durable_histories,
)


class DurableHistoryRestoreGuardTests(unittest.TestCase):
    def setUp(self):
        discovery = patch(
            "scripts.storage.durable_history_restore_guard._discover_durable_task_ids",
            return_value=set(),
        )
        discovery.start()
        self.addCleanup(discovery.stop)

    def make_db(self, path: Path, cursor=(1, "a" * 64), *, with_tasks=True):
        connection = sqlite3.connect(path)
        try:
            if with_tasks:
                connection.execute(
                    "CREATE TABLE semantic_expansion_tasks(task_id TEXT, region_id TEXT, status TEXT DEFAULT 'pending')"
                )
                connection.executemany(
                    "INSERT INTO semantic_expansion_tasks(task_id, region_id) VALUES (?, ?)",
                    [("TASK-A", "225"), ("TASK-B", "225")],
                )
                connection.execute(
                    """CREATE TABLE semantic_expansion_queue_journal_cursors(
                           stream_id TEXT PRIMARY KEY, sequence INTEGER, event_hash TEXT
                       )"""
                )
                if cursor is not None:
                    connection.execute(
                        "INSERT INTO semantic_expansion_queue_journal_cursors VALUES (?, ?, ?)",
                        ("semantic-expansion-region-225", cursor[0], cursor[1]),
                    )
            connection.commit()
        finally:
            connection.close()
        return path

    @patch("scripts.storage.task_result_store._read_verified_ledger", return_value=[])
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    def test_verified_histories_allow_lagging_queue_cursor_and_report_replay(
        self, read_events, verify_chain, verify_anchor, read_ledger
    ):
        events = [
            {"sequence": 1, "event_hash": "a" * 64},
            {"sequence": 2, "event_hash": "b" * 64},
        ]
        read_events.return_value = events
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(Path(directory) / "registry.sqlite")
            result = verify_registry_durable_histories("owner/repo", database, runner=object())
        self.assertEqual(result, {
            "status": "verified",
            "task_count": 2,
            "queue_stream_count": 1,
            "queue_replay_required": 1,
        })
        self.assertEqual(read_ledger.call_count, 2)
        self.assertEqual(verify_anchor.call_count, 2)
        self.assertEqual(
            verify_anchor.call_args_list[0].args,
            ("owner/repo", "TASK-A", 0, "0" * 64),
        )

    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    def test_cursor_ahead_of_remote_queue_history_blocks_restore(self, read_events, verify_chain):
        read_events.return_value = [{"sequence": 1, "event_hash": "a" * 64}]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(2, "b" * 64)
            )
            with self.assertRaisesRegex(RuntimeError, "ahead of durable history"):
                verify_registry_durable_histories("owner/repo", database, runner=object())

    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    def test_divergent_queue_cursor_blocks_restore(self, read_events, verify_chain):
        read_events.return_value = [{"sequence": 1, "event_hash": "a" * 64}]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(1, "c" * 64)
            )
            with self.assertRaisesRegex(RuntimeError, "diverges"):
                verify_registry_durable_histories("owner/repo", database, runner=object())

    @patch("scripts.storage.task_result_store._read_verified_ledger", return_value=[])
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    def test_publication_mode_rejects_lagging_queue_cursor(
        self, read_events, verify_chain, verify_anchor, read_ledger
    ):
        read_events.return_value = [
            {"sequence": 1, "event_hash": "a" * 64},
            {"sequence": 2, "event_hash": "b" * 64},
        ]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(Path(directory) / "registry.sqlite")
            with self.assertRaisesRegex(RuntimeError, "publication blocked.*queue replay"):
                verify_registry_durable_histories(
                    "owner/repo", database, runner=object(),
                    require_queue_fully_replayed=True,
                )
        read_ledger.assert_not_called()

    @patch("scripts.storage.lineage_recovery_guard.verify_successful_task_lineage",
           side_effect=RuntimeError("lineage mismatch"))
    @patch("scripts.storage.task_result_store._read_verified_ledger", return_value=[])
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    def test_successful_outcome_with_missing_lineage_blocks_registry_verification(
        self, read_events, verify_chain, verify_anchor, read_ledger, verify_lineage
    ):
        read_events.return_value = [{
            "sequence": 1, "event_hash": "a" * 64,
            "event_type": "task_outcome_recorded",
            "payload": {"task_id": "TASK-A", "outcome": "collected",
                        "update_task_status": False},
        }]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(1, "a" * 64)
            )
            with self.assertRaisesRegex(RuntimeError, "lineage mismatch"):
                verify_registry_durable_histories(
                    "owner/repo", database, runner=object(),
                )
        verify_lineage.assert_called_once()

    @patch("scripts.storage.task_result_store._read_verified_ledger", return_value=[])
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    @patch("scripts.storage.lineage_recovery_guard.verify_successful_task_lineage",
           return_value={"status": "verified"})
    def test_journaled_collected_status_cannot_regress_to_pending(
        self, verify_lineage, read_events, verify_chain, verify_anchor, read_ledger
    ):
        read_events.return_value = [{
            "sequence": 1, "event_hash": "a" * 64,
            "event_type": "task_outcome_recorded",
            "recorded_at": "t1",
            "payload": {"batch_run_id": "batch-a", "task_id": "TASK-A",
                        "outcome": "collected", "task_run_id": None, "error": None,
                        "update_task_status": True},
        }]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(1, "a" * 64)
            )
            with self.assertRaisesRegex(RuntimeError, "status differs from durable queue outcome"):
                verify_registry_durable_histories("owner/repo", database, runner=object())
        read_ledger.assert_not_called()

    @patch("scripts.storage.task_result_store._read_verified_ledger", return_value=[])
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    def test_batch_task_outcome_cannot_regress_behind_queue_journal(
        self, read_events, verify_chain, verify_anchor, read_ledger
    ):
        read_events.return_value = [
            {
                "sequence": 1, "event_hash": "a" * 64,
                "event_type": "batch_created", "recorded_at": "t0",
                "stream_id": "semantic-expansion-region-225",
                "precondition": {"task_status_in": ["pending", "queued", "failed", "collected"], "batch_id_absent_or_same_task_set": True},
                "payload": {"batch_run_id": "batch-a", "task_ids": ["TASK-A"]},
            },
            {
                "sequence": 2, "event_hash": "b" * 64,
                "event_type": "task_outcome_recorded", "recorded_at": "t1",
                "stream_id": "semantic-expansion-region-225",
                "precondition": {"previous_outcome": "pending", "previous_recorded_at": "t0"},
                "payload": {"batch_run_id": "batch-a", "task_id": "TASK-A",
                            "outcome": "failed", "task_run_id": None, "error": None,
                            "update_task_status": False},
            },
        ]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(2, "b" * 64)
            )
            with sqlite3.connect(database) as connection:
                connection.execute(
                    "CREATE TABLE semantic_expansion_batch_tasks("
                    "batch_run_id TEXT, task_id TEXT, task_run_id TEXT, "
                    "outcome TEXT, recorded_at TEXT)"
                )
                connection.execute(
                    "INSERT INTO semantic_expansion_batch_tasks VALUES "
                    "('batch-a', 'task-a', NULL, 'pending', 't0')"
                )
            with self.assertRaisesRegex(RuntimeError, "batch-task association differs"):
                verify_registry_durable_histories("owner/repo", database, runner=object())
        read_ledger.assert_not_called()

    @patch("scripts.storage.task_result_store._read_verified_ledger", return_value=[])
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    def test_batch_finalization_status_cannot_regress_behind_queue_journal(
        self, read_events, verify_chain, verify_anchor, read_ledger
    ):
        read_events.return_value = [
            {
                "sequence": 1, "event_hash": "a" * 64,
                "event_type": "batch_created", "recorded_at": "t0",
                "stream_id": "semantic-expansion-region-225",
                "precondition": {"task_status_in": ["pending", "queued", "failed", "collected"], "batch_id_absent_or_same_task_set": True},
                "payload": {"batch_run_id": "batch-a", "task_ids": ["TASK-A", "TASK-B"]},
            },
            {
                "sequence": 2, "event_hash": "b" * 64,
                "event_type": "batch_finalized", "recorded_at": "t1",
                "stream_id": "semantic-expansion-region-225",
                "precondition": {"outcome_fingerprint": "0" * 64},
                "payload": {"batch_run_id": "batch-a", "status": "succeeded",
                            "counts": {}, "total": 2, "outcome_fingerprint": "0" * 64},
            },
        ]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(2, "b" * 64)
            )
            with sqlite3.connect(database) as connection:
                connection.execute(
                    "CREATE TABLE pipeline_runs(run_id TEXT, stage TEXT, status TEXT)"
                )
                connection.execute(
                    "INSERT INTO pipeline_runs VALUES "
                    "('batch-a', 'semantic_expansion_batch', 'running')"
                )
                connection.execute(
                    "CREATE TABLE semantic_expansion_batch_tasks("
                    "batch_run_id TEXT, task_id TEXT, task_run_id TEXT, "
                    "outcome TEXT, recorded_at TEXT)"
                )
                connection.executemany(
                    "INSERT INTO semantic_expansion_batch_tasks VALUES "
                    "('batch-a', ?, NULL, 'pending', 't0')",
                    [("TASK-A",), ("TASK-B",)],
                )
            with self.assertRaisesRegex(RuntimeError, "batch status differs from durable finalization"):
                verify_registry_durable_histories("owner/repo", database, runner=object())
        read_ledger.assert_not_called()

    @patch("scripts.storage.task_result_store._read_verified_ledger", return_value=[])
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    def test_batch_created_membership_includes_pending_tasks(
        self, read_events, verify_chain, verify_anchor, read_ledger
    ):
        read_events.return_value = [{
            "sequence": 1, "event_hash": "a" * 64,
            "event_type": "batch_created", "stream_id": "semantic-expansion-region-225",
            "payload": {"batch_run_id": "batch-a", "task_ids": ["TASK-A", "TASK-B"]},
        }]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(1, "a" * 64)
            )
            with sqlite3.connect(database) as connection:
                connection.execute(
                    "CREATE TABLE semantic_expansion_batch_tasks("
                    "batch_run_id TEXT, task_id TEXT, task_run_id TEXT, "
                    "outcome TEXT, recorded_at TEXT)"
                )
                connection.execute(
                    "INSERT INTO semantic_expansion_batch_tasks VALUES "
                    "('batch-a', 'task-a', NULL, 'pending', 't0')"
                )
            with self.assertRaisesRegex(RuntimeError, "batch membership differs"):
                verify_registry_durable_histories("owner/repo", database, runner=object())
        read_ledger.assert_not_called()

    @patch("scripts.storage.task_result_store._read_verified_ledger", return_value=[])
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    def test_batch_finalization_fingerprint_mismatch_blocks_registry(
        self, read_events, verify_chain, verify_anchor, read_ledger
    ):
        read_events.return_value = [{
            "sequence": 1, "event_hash": "a" * 64,
            "event_type": "batch_finalized",
            "payload": {"batch_run_id": "batch-a", "status": "succeeded",
                        "counts": {"collected": 1}, "total": 1,
                        "outcome_fingerprint": "0" * 64},
        }]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(1, "a" * 64)
            )
            with sqlite3.connect(database) as connection:
                connection.execute(
                    "CREATE TABLE pipeline_runs(run_id TEXT, stage TEXT, status TEXT)"
                )
                connection.execute(
                    "INSERT INTO pipeline_runs VALUES "
                    "('batch-a', 'semantic_expansion_batch', 'succeeded')"
                )
                connection.execute(
                    "CREATE TABLE semantic_expansion_batch_tasks("
                    "batch_run_id TEXT, task_id TEXT, task_run_id TEXT, "
                    "outcome TEXT, recorded_at TEXT)"
                )
                connection.execute(
                    "INSERT INTO semantic_expansion_batch_tasks VALUES "
                    "('batch-a', 'task-a', 'child-a', 'collected', 't1')"
                )
            with self.assertRaisesRegex(RuntimeError, "finalization fingerprint"):
                verify_registry_durable_histories("owner/repo", database, runner=object())
        read_ledger.assert_not_called()

    @patch("scripts.storage.task_result_store._read_verified_ledger_hash", return_value="b" * 64)
    @patch("scripts.storage.task_result_store._read_verified_ledger")
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events", return_value=[])
    def test_durable_task_request_must_exist_in_global_rate_limit_log(
        self, read_events, verify_chain, verify_anchor, read_ledger, read_hash
    ):
        read_ledger.side_effect = [
            [{"request_id": "request-1", "service": "yandex_wordstat",
              "requested_at": 100.0}],
            [],
        ]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(0, "0" * 64)
            )
            with sqlite3.connect(database) as connection:
                connection.execute(
                    "CREATE TABLE api_request_log("
                    "request_id TEXT PRIMARY KEY, service TEXT, requested_at REAL)"
                )
            with self.assertRaisesRegex(RuntimeError, "differs from durable task ledger"):
                verify_registry_durable_histories("owner/repo", database, runner=object())
        self.assertEqual(verify_anchor.call_count, 2)
        self.assertEqual(
            verify_anchor.call_args_list[0].args,
            ("owner/repo", "TASK-A", 1, "b" * 64),
        )
        self.assertIn("runner", verify_anchor.call_args_list[0].kwargs)

    @patch("scripts.storage.task_result_store._read_verified_ledger", return_value=[])
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events")
    def test_initial_task_status_cannot_regress_from_durable_enqueue_event(
        self, read_events, verify_chain, verify_anchor, read_ledger
    ):
        lineage = [{
            "parent_keyword_id": "parent",
            "source_observation_id": "observation-1",
            "root_keyword_id": "root",
            "depth": 1,
            "source_run_id": "source-run",
            "created_at": "t0",
        }]
        read_events.return_value = [{
            "sequence": 1, "event_hash": "a" * 64,
            "event_type": "tasks_enqueued",
            "stream_id": "semantic-expansion-region-225",
            "payload": {
                "region_id": "225",
                "tasks": [{
                    "task_id": "TASK-A", "keyword_id": "keyword-a",
                    "region_id": "225", "status": "queued", "lineage": lineage,
                }],
            },
        }]
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(1, "a" * 64)
            )
            with self.assertRaisesRegex(RuntimeError, "status differs from durable queue outcome"):
                verify_registry_durable_histories("owner/repo", database, runner=object())
        read_ledger.assert_not_called()

    def test_discovery_includes_standalone_task_intent_releases(self):
        releases = [{
            "id": 101, "tag_name": "wordstat-TASK-INTENT-WORDSTAT-123",
            "draft": False, "prerelease": False,
        }]
        refs = [{"ref": "refs/tags/wordstat-TASK-INTENT-WORDSTAT-123"}]
        with patch(
            "scripts.storage.github_release_store._run",
            side_effect=[json.dumps(releases), json.dumps(refs), json.dumps([])],
        ):
            task_ids = _discover_durable_task_ids("owner/repo", runner=object())
        self.assertEqual(task_ids, {"WORDSTAT-123"})

    def test_discovery_rejects_orphaned_task_intent_tag(self):
        releases = [{
            "id": 101, "tag_name": "wordstat-TASK-INTENT-WORDSTAT-123",
            "draft": False, "prerelease": False,
        }]
        with patch(
            "scripts.storage.github_release_store._run",
            side_effect=[json.dumps(releases), json.dumps([]), json.dumps([])],
        ):
            with self.assertRaisesRegex(RuntimeError, "Release/tag mismatch"):
                _discover_durable_task_ids("owner/repo", runner=object())

    def test_discovery_accepts_anchor_release_bound_to_intent(self):
        import hashlib
        task_id = "WORDSTAT-123"
        intent_tag = f"wordstat-TASK-INTENT-{task_id}"
        anchor_tag = "wordstat-ledger-anchors-" + hashlib.sha256(
            task_id.encode("utf-8")
        ).hexdigest()[:32]
        releases = [
            {"id": 101, "tag_name": intent_tag, "draft": False, "prerelease": False},
            {"id": 202, "tag_name": anchor_tag, "draft": False, "prerelease": False},
        ]
        intent_refs = [{"ref": f"refs/tags/{intent_tag}"}]
        anchor_refs = [{"ref": f"refs/tags/{anchor_tag}"}]
        with patch("scripts.storage.github_release_store._run", side_effect=[
            json.dumps(releases), json.dumps(intent_refs), json.dumps(anchor_refs),
        ]):
            self.assertEqual(
                _discover_durable_task_ids("owner/repo", runner=object()),
                {task_id},
            )

    def test_discovery_rejects_orphaned_anchor_release_without_intent(self):
        anchor_tag = "wordstat-ledger-anchors-" + "a" * 32
        releases = [{"id": 202, "tag_name": anchor_tag, "draft": False, "prerelease": False}]
        anchor_refs = [{"ref": f"refs/tags/{anchor_tag}"}]
        with patch("scripts.storage.github_release_store._run", side_effect=[
            json.dumps(releases), json.dumps([]), json.dumps(anchor_refs),
        ]):
            with self.assertRaisesRegex(RuntimeError, "orphan task request anchor"):
                _discover_durable_task_ids("owner/repo", runner=object())

    def test_discovery_rejects_anchor_release_tag_ref_mismatch(self):
        anchor_tag = "wordstat-ledger-anchors-" + "b" * 32
        releases = [{"id": 203, "tag_name": anchor_tag, "draft": False, "prerelease": False}]
        with patch("scripts.storage.github_release_store._run", side_effect=[
            json.dumps(releases), json.dumps([]), json.dumps([]),
        ]):
            with self.assertRaisesRegex(RuntimeError, "anchor Release/tag mismatch"):
                _discover_durable_task_ids("owner/repo", runner=object())

    @patch("scripts.storage.task_result_store._read_verified_ledger_hash", return_value="a" * 64)
    @patch("scripts.storage.task_result_store._read_verified_ledger")
    @patch("scripts.storage.task_request_anchor_store.verify_task_request_anchor")
    @patch("scripts.storage.queue_journal_schema.verify_queue_event_chain")
    @patch("scripts.storage.queue_journal_release_store.read_queue_events", return_value=[])
    def test_same_request_id_cannot_be_reused_across_task_ledgers(
        self, read_events, verify_chain, verify_anchor, read_ledger, read_hash
    ):
        shared = [{
            "request_id": "shared-request-id",
            "service": "yandex_wordstat",
            "requested_at": 1_700_000_000.0,
        }]
        read_ledger.return_value = shared
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "registry.sqlite", cursor=(0, "0" * 64)
            )
            with self.assertRaisesRegex(RuntimeError, "conflict on API request reservation"):
                verify_registry_durable_histories(
                    "owner/repo", database, runner=object()
                )
        self.assertEqual(read_ledger.call_count, 2)
    def test_snapshot_without_task_schema_is_explicitly_unavailable(self):
        with tempfile.TemporaryDirectory() as directory:
            database = self.make_db(
                Path(directory) / "legacy.sqlite", with_tasks=False
            )
            result = verify_registry_durable_histories(
                "owner/repo", database, runner=object()
            )
        self.assertEqual(result["status"], "unavailable")


if __name__ == "__main__":
    unittest.main()
