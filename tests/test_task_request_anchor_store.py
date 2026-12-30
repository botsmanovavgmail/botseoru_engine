from __future__ import annotations

import json
import unittest

from scripts.storage.task_request_anchor_store import (
    _anchor_tag,
    record_task_request_anchor,
    verify_task_request_anchor,
)
from tests.test_github_release_store import FakeGh


class TaskRequestAnchorStoreTests(unittest.TestCase):
    def setUp(self):
        self.gh = FakeGh()

    def test_anchor_is_created_and_exact_retry_is_idempotent(self):
        first = record_task_request_anchor(
            "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
        )
        again = record_task_request_anchor(
            "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
        )
        self.assertEqual(first, again)
        self.assertEqual(len(self.gh.releases[_anchor_tag("EXP-42")]), 1)
        self.assertEqual(
            verify_task_request_anchor(
                "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
            ),
            first,
        )

    def test_different_tasks_use_independent_anchor_releases(self):
        record_task_request_anchor(
            "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
        )
        record_task_request_anchor(
            "Metallianoru/scripts", "EXP-43", 1, "b" * 64, runner=self.gh
        )
        self.assertNotEqual(_anchor_tag("EXP-42"), _anchor_tag("EXP-43"))
        self.assertEqual(len(self.gh.releases[_anchor_tag("EXP-42")]), 1)
        self.assertEqual(len(self.gh.releases[_anchor_tag("EXP-43")]), 1)

    def test_anchor_chain_appends_and_detects_sequence_gap(self):
        first = record_task_request_anchor(
            "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
        )
        second = record_task_request_anchor(
            "Metallianoru/scripts", "EXP-42", 2, "b" * 64, runner=self.gh
        )
        self.assertEqual(second["previous_anchor_hash"], first["anchor_hash"])
        with self.assertRaisesRegex(RuntimeError, "sequence gap"):
            record_task_request_anchor(
                "Metallianoru/scripts", "EXP-42", 4, "d" * 64, runner=self.gh
            )

    def test_deleted_task_ledger_tail_is_detected_by_independent_anchor(self):
        record_task_request_anchor(
            "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
        )
        with self.assertRaisesRegex(RuntimeError, "sequence mismatch"):
            verify_task_request_anchor(
                "Metallianoru/scripts", "EXP-42", 0, "0" * 64, runner=self.gh
            )

    def test_anchor_release_rejects_unexpected_assets(self):
        record_task_request_anchor(
            "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
        )
        self.gh.releases[_anchor_tag("EXP-42")]["unrelated.bin"] = b"unexpected"
        with self.assertRaisesRegex(RuntimeError, "unexpected asset"):
            verify_task_request_anchor(
                "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
            )

    def test_incomplete_anchor_download_fails_closed(self):
        record_task_request_anchor(
            "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
        )
        original = self.gh.__call__

        def omit_downloaded_asset(args, check, capture_output, text):
            result = original(args, check, capture_output, text)
            if args[2] == "download":
                folder = args[args.index("--dir") + 1]
                for path in __import__("pathlib").Path(folder).glob("anchor-*.json"):
                    path.unlink()
            return result

        with self.assertRaisesRegex(RuntimeError, "incompletely downloaded"):
            verify_task_request_anchor(
                "Metallianoru/scripts", "EXP-42", 1, "a" * 64,
                runner=omit_downloaded_asset,
            )

    def test_anchor_hash_mismatch_fails_closed(self):
        record_task_request_anchor(
            "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
        )
        name = "anchor-EXP-42-00000001.json"
        payload = json.loads(self.gh.releases[_anchor_tag("EXP-42")][name])
        payload["event_hash"] = "f" * 64
        self.gh.releases[_anchor_tag("EXP-42")][name] = (
            json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode()
        with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
            verify_task_request_anchor(
                "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
            )

    def test_anchor_ahead_of_ledger_fails_closed(self):
        record_task_request_anchor(
            "Metallianoru/scripts", "EXP-42", 1, "a" * 64, runner=self.gh
        )
        with self.assertRaisesRegex(RuntimeError, "sequence mismatch"):
            verify_task_request_anchor(
                "Metallianoru/scripts", "EXP-42", 0, "0" * 64, runner=self.gh
            )


if __name__ == "__main__":
    unittest.main()
