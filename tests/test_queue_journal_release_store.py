from __future__ import annotations

import hashlib
import json
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from common.database import connect
from scripts.storage.queue_journal_release_store import (
    append_queue_event,
    read_queue_events,
)
from scripts.storage.queue_journal_service import append_and_replay_queue_event
from scripts.storage.queue_journal_cursor_store import replay_queue_events


class FakeGh:
    def __init__(self):
        self.releases = {}
        self.tag_refs = set()
        self.lock = threading.Lock()
        self.omit_download_names = set()

    def __call__(self, args, check, capture_output, text):
        if args[1] == "api":
            endpoint = args[-1]
            if "/releases?" in endpoint:
                rows = [{"tag_name": tag, "draft": False, "prerelease": False}
                        for tag in self.releases]
                return subprocess.CompletedProcess(args, 0, json.dumps([rows]), "")
            prefix = endpoint.split("/matching-refs/tags/", 1)[1]
            refs = [{"ref": f"refs/tags/{tag}"} for tag in self.tag_refs if tag.startswith(prefix)]
            return subprocess.CompletedProcess(args, 0, json.dumps([refs]), "")
        command = args[2]
        tag = args[3]
        if command == "view":
            if tag not in self.releases:
                raise subprocess.CalledProcessError(1, args, stderr="release not found")
            return subprocess.CompletedProcess(
                args, 0, json.dumps({
                    "assets": [{"name": n} for n in self.releases[tag]],
                    "isDraft": False,
                    "isPrerelease": False,
                }), ""
            )
        if command == "create":
            with self.lock:
                if tag in self.releases:
                    raise subprocess.CalledProcessError(1, args, stderr="already exists")
                self.releases[tag] = {}
                self.tag_refs.add(tag)
            return subprocess.CompletedProcess(args, 0, "", "")
        if command == "upload":
            if tag not in self.releases:
                raise AssertionError("upload before release create")
            with self.lock:
                for filename in args[4:-2]:
                    path = Path(filename)
                    if path.name in self.releases[tag]:
                        raise subprocess.CalledProcessError(1, args, stderr="asset already exists")
                    self.releases[tag][path.name] = path.read_bytes()
            return subprocess.CompletedProcess(args, 0, "", "")
        if command == "download":
            folder = Path(args[args.index("--dir") + 1])
            folder.mkdir(parents=True, exist_ok=True)
            patterns = [args[i + 1] for i, value in enumerate(args) if value == "--pattern"]
            for name, payload in self.releases[tag].items():
                if (not patterns or name in patterns) and name not in self.omit_download_names:
                    (folder / name).write_bytes(payload)
            return subprocess.CompletedProcess(args, 0, "", "")
        raise AssertionError(args)


class QueueJournalReleaseStoreTests(unittest.TestCase):
    def setUp(self):
        self.gh = FakeGh()
        self.stream = "semantic-expansion-region-225"

    def append(self, event_id, kind="task_enqueued", payload=None):
        return append_queue_event(
            "Metallianoru/scripts", self.stream, event_id, kind,
            "2026-12-20T00:00:00Z", payload or {"task_ids": [event_id]},
            {"expected_status": "absent"}, self.gh,
        )

    def test_concurrent_segment_creation_is_reconciled(self):
        def create_then_report_race(args, check, capture_output, text):
            if args[1:3] == ["release", "create"]:
                result = self.gh(args, check, capture_output, text)
                raise subprocess.CalledProcessError(1, args, stderr="release already exists")
            return self.gh(args, check, capture_output, text)

        event = append_queue_event(
            "Metallianoru/scripts", self.stream, "enqueue-race", "task_enqueued",
            "2026-12-20T00:00:00Z", {"task_ids": ["enqueue-race"]},
            {"expected_status": "absent"}, create_then_report_race,
        )
        self.assertEqual(read_queue_events("Metallianoru/scripts", self.stream, self.gh), [event])
        self.assertEqual(len(self.gh.releases), 1)

    def test_published_event_is_replayed_after_crash_before_sqlite_cursor_update(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "registry.sqlite"
            with connect(db_path) as db:
                db.execute("CREATE TABLE applied(event_id TEXT PRIMARY KEY, task_id TEXT NOT NULL)")
            payload = {"task_ids": ["task-after-crash"]}
            precondition = {"expected_status": "absent"}
            # Simulate a runner stopping after the durable Release append but
            # before the SQLite event handler/cursor transaction begins.
            published = append_queue_event(
                "Metallianoru/scripts", self.stream, "crash-recovery-event",
                "task_enqueued", "2026-12-20T00:00:00Z",
                payload, precondition, self.gh,
            )
            with connect(db_path) as db:
                self.assertEqual(
                    db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 0
                )

            def apply(db, event):
                db.execute(
                    "INSERT INTO applied(event_id, task_id) VALUES (?, ?)",
                    (event["event_id"], event["payload"]["task_ids"][0]),
                )

            result = append_and_replay_queue_event(
                db_path, "Metallianoru/scripts", self.stream,
                "crash-recovery-event", "task_enqueued", payload,
                precondition, apply, runner=self.gh,
            )
            self.assertEqual(result["sequence"], 1)
            self.assertEqual(result["applied_events"], 1)
            self.assertEqual(published["event_hash"], result["event_hash"])
            with connect(db_path) as db:
                row = db.execute("SELECT event_id, task_id FROM applied").fetchone()
                self.assertEqual(tuple(row), ("crash-recovery-event", "task-after-crash"))

    def test_concurrent_replay_applies_event_once_and_loser_can_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "registry.sqlite"
            with connect(db_path) as db:
                db.execute(
                    "CREATE TABLE applied(event_id TEXT PRIMARY KEY, task_id TEXT NOT NULL)"
                )
            event = self.append("concurrent-replay-event")
            events = read_queue_events("Metallianoru/scripts", self.stream, self.gh)
            barrier = threading.Barrier(2)
            calls_lock = threading.Lock()
            initial_cursor_reads = 0
            original_get_cursor = __import__(
                "scripts.storage.queue_journal_cursor_store",
                fromlist=["get_cursor"],
            ).get_cursor

            def synchronized_get_cursor(path, stream_id):
                nonlocal initial_cursor_reads
                cursor = original_get_cursor(path, stream_id)
                with calls_lock:
                    initial_cursor_reads += 1
                    synchronize = initial_cursor_reads <= 2
                if synchronize:
                    barrier.wait(timeout=10)
                return cursor

            def apply(db, current_event):
                db.execute(
                    "INSERT INTO applied(event_id, task_id) VALUES (?, ?)",
                    (
                        current_event["event_id"],
                        current_event["payload"]["task_ids"][0],
                    ),
                )

            with patch(
                "scripts.storage.queue_journal_cursor_store.get_cursor",
                side_effect=synchronized_get_cursor,
            ):
                with ThreadPoolExecutor(max_workers=2) as pool:
                    futures = [
                        pool.submit(
                            replay_queue_events, db_path, self.stream, events, apply
                        )
                        for _ in range(2)
                    ]
                    outcomes = []
                    for future in futures:
                        try:
                            outcomes.append(future.result(timeout=15))
                        except RuntimeError as exc:
                            outcomes.append(exc)

            successes = [item for item in outcomes if isinstance(item, dict)]
            conflicts = [item for item in outcomes if isinstance(item, RuntimeError)]
            self.assertEqual(len(successes), 1)
            self.assertEqual(len(conflicts), 1)
            self.assertIn("cursor changed during replay", str(conflicts[0]))

            # A fresh retry observes the advanced cursor and safely skips the
            # already committed event instead of applying it a second time.
            retried = replay_queue_events(db_path, self.stream, events, apply)
            self.assertEqual(retried["sequence"], event["sequence"])
            self.assertEqual(retried["applied_events"], 0)
            with connect(db_path) as db:
                self.assertEqual(
                    db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 1
                )

    def _concurrent_append(self, payloads):
        barrier = threading.Barrier(2)

        def synchronized_runner(args, check, capture_output, text):
            if args[1:3] == ["release", "upload"]:
                barrier.wait(timeout=10)
            return self.gh(args, check, capture_output, text)

        def append_payload(payload):
            return append_queue_event(
                "Metallianoru/scripts", self.stream, "concurrent-asset-event",
                "task_enqueued", "2026-12-20T00:00:00Z", payload,
                {"expected_status": "absent"}, synchronized_runner,
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(append_payload, payload) for payload in payloads]
            outcomes = []
            for future in futures:
                try:
                    outcomes.append(future.result(timeout=15))
                except RuntimeError as exc:
                    outcomes.append(exc)
                except subprocess.CalledProcessError as exc:
                    outcomes.append(exc)
        return outcomes

    def test_concurrent_identical_asset_upload_is_idempotent(self):
        payload = {"task_ids": ["same-task"]}
        outcomes = self._concurrent_append([payload, payload])
        self.assertEqual(len(outcomes), 2)
        self.assertTrue(all(isinstance(item, dict) for item in outcomes))
        self.assertEqual(outcomes[0], outcomes[1])
        self.assertEqual(
            read_queue_events("Metallianoru/scripts", self.stream, self.gh),
            [outcomes[0]],
        )

    def test_concurrent_conflicting_asset_upload_fails_closed(self):
        outcomes = self._concurrent_append([
            {"task_ids": ["task-version-a"]},
            {"task_ids": ["task-version-b"]},
        ])
        successes = [item for item in outcomes if isinstance(item, dict)]
        failures = [item for item in outcomes if isinstance(item, RuntimeError)]
        self.assertEqual(len(successes), 1)
        self.assertEqual(len(failures), 1)
        self.assertIn("conflicting queue event asset", str(failures[0]))
        events = read_queue_events("Metallianoru/scripts", self.stream, self.gh)
        self.assertEqual(events, successes)

        # A retry with the losing payload cannot replace the winning asset.
        losing_payload = (
            {"task_ids": ["task-version-b"]}
            if successes[0]["payload"] == {"task_ids": ["task-version-a"]}
            else {"task_ids": ["task-version-a"]}
        )
        with self.assertRaisesRegex(RuntimeError, "conflicting queue event retry"):
            self.append("concurrent-asset-event", payload=losing_payload)

    def test_different_events_competing_for_sequence_retry_at_next_sequence(self):
        barrier = threading.Barrier(2)

        def synchronized_runner(args, check, capture_output, text):
            if args[1:3] == ["release", "upload"]:
                barrier.wait(timeout=10)
            return self.gh(args, check, capture_output, text)

        def append_event(event_id):
            return append_queue_event(
                "Metallianoru/scripts", self.stream, event_id, "task_enqueued",
                "2026-12-20T00:00:00Z", {"task_ids": [event_id]},
                {"expected_status": "absent"}, synchronized_runner,
            )

        event_ids = ["sequence-race-a", "sequence-race-b"]
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(append_event, event_id) for event_id in event_ids]
            outcomes = []
            for future in futures:
                try:
                    outcomes.append(future.result(timeout=15))
                except RuntimeError as exc:
                    outcomes.append(exc)

        winners = [item for item in outcomes if isinstance(item, dict)]
        conflicts = [item for item in outcomes if isinstance(item, RuntimeError)]
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(conflicts), 1)
        self.assertIn("conflicting queue event asset", str(conflicts[0]))

        winner = winners[0]
        losing_id = next(event_id for event_id in event_ids if event_id != winner["event_id"])
        # A fresh call rereads the durable head, then appends the losing event
        # at sequence 2 instead of attempting to overwrite sequence 1.
        retried = self.append(losing_id)
        self.assertEqual(retried["sequence"], 2)
        events = read_queue_events("Metallianoru/scripts", self.stream, self.gh)
        self.assertEqual([event["event_id"] for event in events], [
            winner["event_id"], losing_id
        ])
        self.assertEqual(events[1]["previous_event_hash"], winner["event_hash"])

    def test_append_and_full_chain_restore(self):
        first = self.append("enqueue-001")
        second = self.append("enqueue-002")
        events = read_queue_events("Metallianoru/scripts", self.stream, self.gh)
        self.assertEqual(events, [first, second])
        self.assertEqual(events[-1]["previous_event_hash"], first["event_hash"])

    def test_exact_retry_is_idempotent(self):
        first = self.append("enqueue-001")
        again = self.append("enqueue-001")
        self.assertEqual(first, again)
        self.assertEqual(len(read_queue_events("Metallianoru/scripts", self.stream, self.gh)), 1)

    def test_conflicting_retry_payload_is_rejected(self):
        self.append("enqueue-001")
        with self.assertRaisesRegex(RuntimeError, "conflicting queue event retry"):
            self.append("enqueue-001", payload={"task_ids": ["different"]})

    def test_asset_tampering_fails_closed(self):
        self.append("enqueue-001")
        tag = next(iter(self.gh.releases))
        name = next(iter(self.gh.releases[tag]))
        self.gh.releases[tag][name] += b"tampered"
        with self.assertRaises(RuntimeError):
            read_queue_events("Metallianoru/scripts", self.stream, self.gh)

    def test_segment_rollover_and_asset_limit(self):
        with patch("scripts.storage.queue_journal_release_store._SEGMENT_ASSET_LIMIT", 2):
            self.append("enqueue-001")
            self.append("enqueue-002")
            self.append("enqueue-003")
            events = read_queue_events("Metallianoru/scripts", self.stream, self.gh)
        self.assertEqual(len(events), 3)
        self.assertEqual(len(self.gh.releases), 2)

    def test_missing_segment_fails_closed(self):
        with patch("scripts.storage.queue_journal_release_store._SEGMENT_ASSET_LIMIT", 1):
            self.append("enqueue-001")
            self.append("enqueue-002")
        last = sorted(self.gh.releases)[-1]
        del self.gh.releases[last]
        with self.assertRaises(RuntimeError):
            read_queue_events("Metallianoru/scripts", self.stream, self.gh)


    def test_inventory_asset_missing_from_download_fails_closed(self):
        self.append("download-gap")
        tag = next(iter(self.gh.releases))
        name = next(iter(self.gh.releases[tag]))
        self.gh.omit_download_names.add(name)
        with self.assertRaisesRegex(RuntimeError, "could not be fully downloaded"):
            read_queue_events("Metallianoru/scripts", self.stream, self.gh)

    def test_truncated_json_asset_fails_closed_and_blocks_append(self):
        self.append("valid-before-corruption")
        tag = next(iter(self.gh.releases))
        name = next(iter(self.gh.releases[tag]))
        self.gh.releases[tag][name] = b'{"schema_version":1,"stream_id":'
        with self.assertRaisesRegex(RuntimeError, "invalid queue event asset"):
            read_queue_events("Metallianoru/scripts", self.stream, self.gh)
        with self.assertRaisesRegex(RuntimeError, "invalid queue event asset"):
            self.append("must-not-append")

    def test_hash_chain_corruption_blocks_service_before_local_apply(self):
        self.append("chain-event-one")
        self.append("chain-event-two")
        tag = next(iter(self.gh.releases))
        name = "event-000000000002.json"
        event = json.loads(self.gh.releases[tag][name])
        event["previous_event_hash"] = "f" * 64
        body = {key: value for key, value in event.items() if key != "event_hash"}
        canonical = json.dumps(
            body, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        )
        event["event_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self.gh.releases[tag][name] = (
            json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n"
        ).encode("utf-8")
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "registry.sqlite"
            with connect(db_path) as db:
                db.execute("CREATE TABLE applied(event_id TEXT PRIMARY KEY)")
            applied = []

            def apply(db, current_event):
                applied.append(current_event["event_id"])
                db.execute("INSERT INTO applied(event_id) VALUES (?)", (current_event["event_id"],))

            with self.assertRaisesRegex(ValueError, "hash-chain mismatch"):
                append_and_replay_queue_event(
                    db_path, "Metallianoru/scripts", self.stream,
                    "new-event", "task_enqueued", {"task_ids": ["new-task"]},
                    {"expected_status": "absent"}, apply, runner=self.gh,
                )
            self.assertEqual(applied, [])
            with connect(db_path) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 0)


    def test_manual_repair_of_corrupt_asset_allows_safe_replay_retry(self):
        first = self.append("repair-event-one")
        second = self.append("repair-event-two")
        tag = next(iter(self.gh.releases))
        name = "event-000000000002.json"
        original = self.gh.releases[tag][name]
        event = json.loads(original)
        event["previous_event_hash"] = "f" * 64
        body = {key: value for key, value in event.items() if key != "event_hash"}
        canonical = json.dumps(
            body, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        )
        event["event_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self.gh.releases[tag][name] = (
            json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n"
        ).encode("utf-8")

        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "registry.sqlite"
            with connect(db_path) as db:
                db.execute("CREATE TABLE applied(event_id TEXT PRIMARY KEY)")
            applied = []

            def apply(db, current_event):
                applied.append(current_event["event_id"])
                db.execute(
                    "INSERT INTO applied(event_id) VALUES (?)",
                    (current_event["event_id"],),
                )

            with self.assertRaisesRegex(ValueError, "hash-chain mismatch"):
                append_and_replay_queue_event(
                    db_path, "Metallianoru/scripts", self.stream,
                    "repair-retry-event", "task_enqueued",
                    {"task_ids": ["after-repair"]}, {"expected_status": "absent"},
                    apply, runner=self.gh,
                )
            self.assertEqual(applied, [])
            with connect(db_path) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 0)

            # Operator restores the exact previously verified bytes. The next
            # attempt must re-validate the entire stream before append/replay.
            self.gh.releases[tag][name] = original
            result = append_and_replay_queue_event(
                db_path, "Metallianoru/scripts", self.stream,
                "repair-retry-event", "task_enqueued",
                {"task_ids": ["after-repair"]}, {"expected_status": "absent"},
                apply, runner=self.gh,
            )
            self.assertEqual(result["sequence"], 3)
            self.assertEqual(result["applied_events"], 3)
            self.assertEqual(applied, [
                first["event_id"], second["event_id"], "repair-retry-event"
            ])
            with connect(db_path) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 3)


if __name__ == "__main__":
    unittest.main()
