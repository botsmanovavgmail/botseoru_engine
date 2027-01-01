from __future__ import annotations

import json
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path

from common.database import connect
from scripts.storage.queue_journal_cursor_store import ensure_cursor_schema, get_cursor
from scripts.storage.queue_journal_release_store import append_queue_event, read_queue_events
from scripts.storage.queue_journal_service import append_and_replay_queue_event


class FakeGh:
    def __init__(self):
        self.releases = {}
        self.tag_refs = set()
        self.lock = threading.Lock()

    def __call__(self, args, check, capture_output, text):
        if args[1] == "api":
            endpoint = args[-1]
            if "/releases?" in endpoint:
                rows = [{"tag_name": tag, "draft": False, "prerelease": False}
                        for tag in self.releases]
                return subprocess.CompletedProcess(args, 0, json.dumps([rows]), "")
            prefix = endpoint.split("/matching-refs/tags/", 1)[1]
            refs = [{"ref": f"refs/tags/{tag}"} for tag in self.tag_refs
                    if tag.startswith(prefix)]
            return subprocess.CompletedProcess(args, 0, json.dumps([refs]), "")
        command = args[2]
        tag = args[3]
        if command == "view":
            if tag not in self.releases:
                raise subprocess.CalledProcessError(1, args, stderr="release not found")
            assets = [{"name": name} for name in self.releases[tag]]
            return subprocess.CompletedProcess(args, 0, json.dumps({"assets": assets, "isDraft": False, "isPrerelease": False}), "")
        if command == "create":
            with self.lock:
                if tag in self.releases:
                    raise subprocess.CalledProcessError(1, args, stderr="already exists")
                self.releases[tag] = {}
                self.tag_refs.add(tag)
            return subprocess.CompletedProcess(args, 0, "", "")
        if command == "upload":
            with self.lock:
                if tag not in self.releases:
                    raise AssertionError("upload before release create")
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
                if not patterns or name in patterns:
                    (folder / name).write_bytes(payload)
            return subprocess.CompletedProcess(args, 0, "", "")
        raise AssertionError(args)


class QueueJournalServiceCursorPreflightTests(unittest.TestCase):
    def setUp(self):
        self.gh = FakeGh()
        self.stream = "semantic-expansion-region-225"

    def _database(self, path: Path, sequence: int, event_hash: str) -> Path:
        with connect(path) as db:
            db.execute("CREATE TABLE applied(event_id TEXT PRIMARY KEY)")
        ensure_cursor_schema(path)
        if sequence:
            with connect(path) as db:
                db.execute(
                    """
                    INSERT INTO semantic_expansion_queue_journal_cursors(
                        stream_id, sequence, event_hash, updated_at
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (self.stream, sequence, event_hash, "2026-12-22T00:00:00Z"),
                )
        return path

    def _apply(self, db, event):
        db.execute("INSERT INTO applied(event_id) VALUES (?)", (event["event_id"],))

    def test_cursor_ahead_blocks_append_without_extending_remote_journal(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = self._database(Path(directory) / "registry.sqlite", 1, "a" * 64)
            with self.assertRaisesRegex(RuntimeError, "cursor is ahead"):
                append_and_replay_queue_event(
                    db_path, "Metallianoru/scripts", self.stream,
                    "must-not-publish", "task_enqueued", {"task_ids": ["new-task"]},
                    {"expected_status": "absent"}, self._apply, runner=self.gh,
                )
            self.assertEqual(read_queue_events("Metallianoru/scripts", self.stream, self.gh), [])
            self.assertEqual(get_cursor(db_path, self.stream)["sequence"], 1)
            with connect(db_path) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 0)

    def test_cursor_hash_mismatch_blocks_append_without_remote_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "registry.sqlite"
            published = append_queue_event(
                "Metallianoru/scripts", self.stream, "existing-event", "task_enqueued",
                "2026-12-22T00:00:00Z", {"task_ids": ["existing-task"]},
                {"expected_status": "absent"}, self.gh,
            )
            self._database(db_path, 1, "f" * 64)
            with self.assertRaisesRegex(RuntimeError, "cursor hash"):
                append_and_replay_queue_event(
                    db_path, "Metallianoru/scripts", self.stream,
                    "must-not-publish", "task_enqueued", {"task_ids": ["new-task"]},
                    {"expected_status": "absent"}, self._apply, runner=self.gh,
                )
            self.assertEqual(
                read_queue_events("Metallianoru/scripts", self.stream, self.gh),
                [published],
            )
            self.assertEqual(get_cursor(db_path, self.stream)["event_hash"], "f" * 64)
            with connect(db_path) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM applied").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
