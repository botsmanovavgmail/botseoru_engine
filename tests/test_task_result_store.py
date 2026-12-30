from __future__ import annotations

import json
import hashlib
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.storage.task_result_store import (
    mark_task_attempt_started,
    mark_v2_task_attempt_started,
    record_task_request_event,
    record_v2_task_request_event,
    record_v2_task_request_event,
    restore_task_request_events,
    restore_task_result,
    stage_task_result,
    stage_v2_task_result,
    stage_v2_task_result,
    TaskAttemptInProgressError,
    _ensure_request_ledger_capacity,
)
from scripts.storage.task_release_namespace import v2_intent_run_id, v2_result_run_id
from tests.test_github_release_store import FakeGh


class TaskResultStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "EXP-42.csv"
        self.source.write_text(
            "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n"
            "стол;стол металлический;123\n",
            encoding="utf-8",
        )
        self.gh = FakeGh()
        self.intent_tag = f"wordstat-{v2_intent_run_id('EXP-42')}"
        self.result_tag = f"wordstat-{v2_result_run_id('EXP-42')}"

    def start_v2(self, runner=None):
        return mark_v2_task_attempt_started(
            "Metallianoru/scripts", "EXP-42", runner or self.gh,
            provenance={
                "region_id": "225",
                "collected_at": "2026-12-30T12:00:00+00:00",
                "source_file": "wordstat-task-EXP-42.csv",
            },
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_stage_and_restore_one_task_result(self):
        self.start_v2()
        staged = stage_v2_task_result("Metallianoru/scripts", "EXP-42", self.source, self.gh)
        self.assertEqual(staged["task_id"], "EXP-42")
        restored = restore_task_result(
            "Metallianoru/scripts", "EXP-42", self.root / "restored", self.gh
        )
        self.assertEqual(restored.read_bytes(), self.source.read_bytes())

    def test_concurrent_first_intent_publishers_cannot_both_claim_task(self):
        nested = {"started": False}

        def interleaved_runner(args, check, capture_output, text=True):
            if (not nested["started"] and args[1:3] == ["release", "view"]
                    and args[3] == self.intent_tag):
                nested["started"] = True
                try:
                    self.gh(args, check, capture_output, text)
                except subprocess.CalledProcessError:
                    # This runner observed "not found"; let a competing runner
                    # publish before this stale observation returns to its caller.
                    self.start_v2()
                    raise
            return self.gh(args, check, capture_output, text)

        with self.assertRaisesRegex(RuntimeError, "different partition data"):
            self.start_v2(interleaved_runner)

        marker = json.loads(
            self.gh.releases[self.intent_tag][
                "wordstat-task-EXP-42.intent.json"
            ]
        )
        self.assertEqual(marker["schema_version"], 4)
        self.assertEqual(marker["namespace_version"], 2)
        self.assertEqual(marker["provenance"]["region_id"], "225")
        self.assertRegex(marker["owner_token"], r"^[0-9a-f]{32}$")
        with self.assertRaises(TaskAttemptInProgressError):
            self.start_v2()

    def test_missing_release_returns_none(self):
        self.assertIsNone(
            restore_task_result(
                "Metallianoru/scripts", "EXP-42", self.root / "restored", self.gh
            )
        )

    def test_access_error_is_not_treated_as_missing_result(self):
        def inaccessible(args, check, capture_output, text):
            raise subprocess.CalledProcessError(
                1, args, stderr="HTTP 404: Not Found"
            )

        with self.assertRaises(subprocess.CalledProcessError):
            restore_task_result(
                "Metallianoru/scripts", "EXP-42", self.root / "restored", inaccessible
            )

    def test_exact_stage_retry_is_idempotent(self):
        self.start_v2()
        first = stage_v2_task_result("Metallianoru/scripts", "EXP-42", self.source, self.gh)
        second = stage_v2_task_result("Metallianoru/scripts", "EXP-42", self.source, self.gh)
        self.assertEqual(first["sha256"], second["sha256"])

    def test_partial_task_result_upload_is_resumed_on_retry(self):
        self.start_v2()
        crashed = {"done": False}

        def crash_after_first_asset(args, check, capture_output, text=True):
            result = self.gh(args, check, capture_output, text)
            if args[1:3] == ["release", "upload"] and args[3] == self.result_tag and not crashed["done"]:
                crashed["done"] = True
                raise subprocess.CalledProcessError(1, args, stderr="simulated runner stop")
            return result

        with self.assertRaises(subprocess.CalledProcessError):
            stage_v2_task_result(
                "Metallianoru/scripts", "EXP-42", self.source, crash_after_first_asset
            )
        self.assertEqual(
            set(self.gh.releases[self.result_tag]),
            {"wordstat-task-EXP-42.csv"},
        )

        staged = stage_v2_task_result(
            "Metallianoru/scripts", "EXP-42", self.source, self.gh
        )
        self.assertEqual(staged["task_id"], "EXP-42")
        self.assertEqual(
            set(self.gh.releases[self.result_tag]),
            {
                "wordstat-task-EXP-42.csv",
                "wordstat-task-EXP-42.csv.manifest.json",
                "wordstat-task-EXP-42.result-binding.json",
            },
        )

    def test_changed_task_result_fails_closed(self):
        self.start_v2()
        stage_v2_task_result("Metallianoru/scripts", "EXP-42", self.source, self.gh)
        self.source.write_text("different result", encoding="utf-8")
        with self.assertRaisesRegex(RuntimeError, "different partition data"):
            stage_v2_task_result("Metallianoru/scripts", "EXP-42", self.source, self.gh)


    def test_existing_intent_without_request_reservation_blocks_takeover(self):
        self.start_v2()
        with self.assertRaises(TaskAttemptInProgressError):
            restore_task_result(
                "Metallianoru/scripts", "EXP-42", self.root / "restored", self.gh
            )
        with self.assertRaises(TaskAttemptInProgressError):
            self.start_v2()


    def test_intent_with_request_reservation_without_result_still_blocks(self):
        self.start_v2()
        record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-uncertain", 1700000001.0,
            runner=self.gh,
        )
        with self.assertRaises(TaskAttemptInProgressError):
            restore_task_result(
                "Metallianoru/scripts", "EXP-42", self.root / "restored", self.gh
            )

    def test_result_restore_rejects_tampered_request_ledger(self):
        self.start_v2()
        record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh
        )
        stage_v2_task_result("Metallianoru/scripts", "EXP-42", self.source, self.gh)

        checkpoint = "ledger-checkpoint-00000001.json"
        payload = json.loads(
            self.gh.releases[self.intent_tag][checkpoint]
        )
        payload["event_hash"] = "f" * 64
        self.gh.releases[self.intent_tag][checkpoint] = (
            json.dumps(payload, sort_keys=True) + "\n"
        ).encode("utf-8")

        with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
            restore_task_result(
                "Metallianoru/scripts", "EXP-42", self.root / "restored", self.gh
            )

    def test_restore_repairs_csv_uploaded_before_manifest_crash(self):
        self.start_v2()
        crashed = {"done": False}

        def crash_after_first_asset(args, check, capture_output, text=True):
            result = self.gh(args, check, capture_output, text)
            if (args[1:3] == ["release", "upload"]
                    and args[3] == self.result_tag
                    and not crashed["done"]):
                crashed["done"] = True
                raise subprocess.CalledProcessError(1, args, stderr="simulated runner stop")
            return result

        with self.assertRaises(subprocess.CalledProcessError):
            stage_v2_task_result(
                "Metallianoru/scripts", "EXP-42", self.source, crash_after_first_asset
            )
        self.assertEqual(
            set(self.gh.releases[self.result_tag]),
            {"wordstat-task-EXP-42.csv"},
        )

        with self.assertRaisesRegex(RuntimeError, "result_inventory"):
            restore_task_result(
                "Metallianoru/scripts", "EXP-42", self.root / "repaired", self.gh
            )
        # V2 recovery is read-only: the task owner may retry staging the
        # exact same bytes, but restore never repairs a partial Release.
        stage_v2_task_result(
            "Metallianoru/scripts", "EXP-42", self.source, self.gh
        )
        restored = restore_task_result(
            "Metallianoru/scripts", "EXP-42", self.root / "repaired", self.gh
        )
        self.assertEqual(restored.read_bytes(), self.source.read_bytes())
        self.assertEqual(
            set(self.gh.releases[self.result_tag]),
            {
                "wordstat-task-EXP-42.csv",
                "wordstat-task-EXP-42.csv.manifest.json",
                "wordstat-task-EXP-42.result-binding.json",
            },
        )

    def test_result_cannot_be_staged_before_intent_marker(self):
        with self.assertRaisesRegex(RuntimeError, "before its paid-attempt marker"):
            stage_v2_task_result("Metallianoru/scripts", "EXP-42", self.source, self.gh)

    def test_partial_intent_marker_blocks_automatic_takeover(self):
        crashed = {"done": False}

        def crash_after_first_asset(args, check, capture_output, text=True):
            result = self.gh(args, check, capture_output, text)
            if args[1:3] == ["release", "upload"] and args[3] == self.intent_tag and not crashed["done"]:
                crashed["done"] = True
                raise subprocess.CalledProcessError(1, args, stderr="simulated runner stop")
            return result

        with self.assertRaises(subprocess.CalledProcessError):
            self.start_v2(crash_after_first_asset)
        self.assertEqual(len(self.gh.releases[self.intent_tag]), 1)

        with self.assertRaises(TaskAttemptInProgressError):
            self.start_v2()
        self.assertEqual(len(self.gh.releases[self.intent_tag]), 1)


    def test_duplicate_attempt_marker_with_reserved_request_is_not_reused(self):
        self.start_v2()
        record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh
        )
        with self.assertRaises(TaskAttemptInProgressError):
            self.start_v2()


    def test_request_events_are_append_only_idempotent_and_restorable(self):
        self.start_v2()
        record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-2", 1700000002.0, runner=self.gh
        )
        record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh
        )
        with self.assertRaisesRegex(RuntimeError, "reservation already exists"):
            record_v2_task_request_event(
                "Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh
            )
        events = restore_task_request_events(
            "Metallianoru/scripts", "EXP-42", runner=self.gh
        )
        self.assertEqual(events, [
            {"request_id": "req-1", "service": "yandex_wordstat", "requested_at": 1700000001.0},
            {"request_id": "req-2", "service": "yandex_wordstat", "requested_at": 1700000002.0},
        ])

    def test_request_ledger_capacity_requires_two_slots_before_append(self):
        _ensure_request_ledger_capacity(998)
        with self.assertRaisesRegex(RuntimeError, "insufficient room"):
            _ensure_request_ledger_capacity(999)
        with self.assertRaises(ValueError):
            _ensure_request_ledger_capacity(-1)

    def test_request_ledger_rejects_unexpected_release_assets(self):
        self.start_v2()
        self.gh.releases[self.intent_tag]["unrelated.bin"] = b"unexpected"
        with self.assertRaisesRegex(RuntimeError, "unexpected asset"):
            restore_task_request_events("Metallianoru/scripts", "EXP-42", runner=self.gh)

    def test_request_ledger_detects_deleted_event(self):
        self.start_v2()
        record_v2_task_request_event("Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh)
        del self.gh.releases[self.intent_tag]["request-event-00000001.json"]
        with self.assertRaisesRegex(RuntimeError, "Missing API request event or checkpoint"):
            restore_task_request_events("Metallianoru/scripts", "EXP-42", runner=self.gh)

    def test_deleted_event_and_checkpoint_tail_is_detected_by_independent_anchor(self):
        self.start_v2()
        record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh
        )
        assets = self.gh.releases[self.intent_tag]
        del assets["request-event-00000001.json"]
        del assets["ledger-checkpoint-00000001.json"]
        with self.assertRaisesRegex(RuntimeError, "anchor_ahead_blocked"):
            restore_task_request_events("Metallianoru/scripts", "EXP-42", runner=self.gh)

    def test_crash_after_checkpoint_reconciles_anchor_before_next_request(self):
        self.start_v2()

        from scripts.storage.task_request_anchor_store import _anchor_tag
        anchor_tag = _anchor_tag("EXP-42")

        def crash_before_anchor_upload(args, check, capture_output, text=True):
            if args[1:3] == ["release", "upload"] and args[3] == anchor_tag:
                raise RuntimeError("synthetic crash before anchor publication")
            return self.gh(args, check, capture_output, text)

        with self.assertRaisesRegex(RuntimeError, "synthetic crash"):
            record_v2_task_request_event(
                "Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0,
                runner=crash_before_anchor_upload,
            )

        # A later reservation first reconciles the ledger-ahead anchor,
        # then appends its own event. Read-only restore alone never repairs.
        record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-2", 1700000002.0,
            runner=self.gh,
        )
        events = restore_task_request_events(
            "Metallianoru/scripts", "EXP-42", runner=self.gh
        )
        self.assertEqual(len(events), 2)
        self.assertIn("anchor-EXP-42-00000001.json", self.gh.releases[anchor_tag])

    def test_restore_repairs_single_uncheckpointed_tail_before_http_can_start(self):
        self.start_v2()
        interrupted = {"done": False}

        def crash_before_checkpoint_upload(args, check, capture_output, text=True):
            if (
                args[1:3] == ["release", "upload"]
                and __import__("pathlib").Path(args[4]).name
                == "ledger-checkpoint-00000001.json"
                and not interrupted["done"]
            ):
                interrupted["done"] = True
                raise RuntimeError("synthetic crash before checkpoint upload")
            return self.gh(args, check, capture_output, text)

        with self.assertRaisesRegex(RuntimeError, "synthetic crash"):
            record_v2_task_request_event(
                "Metallianoru/scripts", "EXP-42", "req-tail", 1700000001.0,
                runner=crash_before_checkpoint_upload,
            )

        assets = self.gh.releases[self.intent_tag]
        self.assertIn("request-event-00000001.json", assets)
        self.assertNotIn("ledger-checkpoint-00000001.json", assets)

        with self.assertRaisesRegex(RuntimeError, "Missing API request event or checkpoint"):
            restore_task_request_events(
                "Metallianoru/scripts", "EXP-42", runner=self.gh
            )
        # The next request reservation repairs the single uncheckpointed tail
        # before it can authorize another provider call.
        record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-next", 1700000002.0,
            runner=self.gh,
        )
        restored = restore_task_request_events(
            "Metallianoru/scripts", "EXP-42", runner=self.gh
        )
        self.assertEqual(len(restored), 2)
        self.assertIn("ledger-checkpoint-00000001.json", assets)
        from scripts.storage.task_request_anchor_store import _anchor_tag
        self.assertIn(
            "anchor-EXP-42-00000001.json",
            self.gh.releases[_anchor_tag("EXP-42")],
        )

    def test_multiple_missing_tail_checkpoints_fail_closed(self):
        self.start_v2()
        for index in range(1, 3):
            record_v2_task_request_event(
                "Metallianoru/scripts", "EXP-42", f"req-{index}",
                1700000000.0 + index, runner=self.gh,
            )
        assets = self.gh.releases[self.intent_tag]
        del assets["ledger-checkpoint-00000001.json"]
        del assets["ledger-checkpoint-00000002.json"]
        with self.assertRaisesRegex(RuntimeError, "Missing API request event or checkpoint"):
            restore_task_request_events(
                "Metallianoru/scripts", "EXP-42", runner=self.gh
            )
        self.assertNotIn("ledger-checkpoint-00000001.json", assets)
        self.assertNotIn("ledger-checkpoint-00000002.json", assets)

    def test_request_ledger_detects_checkpoint_tampering(self):

        self.start_v2()
        record_v2_task_request_event("Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh)
        name = "ledger-checkpoint-00000001.json"
        payload = json.loads(self.gh.releases[self.intent_tag][name])
        payload["event_hash"] = "f" * 64
        self.gh.releases[self.intent_tag][name] = (json.dumps(payload, sort_keys=True) + "\n").encode()
        with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
            restore_task_request_events("Metallianoru/scripts", "EXP-42", runner=self.gh)

    def test_uncheckpointed_legacy_events_fail_closed(self):
        self.start_v2()
        self.gh.releases[self.intent_tag]["request-legacy.json"] = json.dumps({
            "schema_version": 1, "task_id": "EXP-42", "request_id": "legacy",
            "service": "yandex_wordstat", "requested_at": 1700000001.0,
        }).encode()
        with self.assertRaisesRegex(RuntimeError, "Uncheckpointed legacy API request events"):
            restore_task_request_events("Metallianoru/scripts", "EXP-42", runner=self.gh)
    def test_request_ledger_detects_valid_json_tampering(self):
        self.start_v2()
        record_v2_task_request_event("Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh)
        name = "request-event-00000001.json"
        payload = json.loads(self.gh.releases[self.intent_tag][name])
        payload["requested_at"] = 1700000099.0
        self.gh.releases[self.intent_tag][name] = (json.dumps(payload, sort_keys=True) + "\n").encode()
        with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
            restore_task_request_events("Metallianoru/scripts", "EXP-42", runner=self.gh)

    def test_request_ledger_detects_missing_middle_event_and_checkpoint(self):
        self.start_v2()
        for index in range(1, 4):
            record_v2_task_request_event("Metallianoru/scripts", "EXP-42", f"req-{index}", 1700000000.0 + index, runner=self.gh)
        assets = self.gh.releases[self.intent_tag]
        del assets["request-event-00000002.json"]
        del assets["ledger-checkpoint-00000002.json"]
        with self.assertRaisesRegex(RuntimeError, "Missing or extra event/checkpoint sequence"):
            restore_task_request_events("Metallianoru/scripts", "EXP-42", runner=self.gh)

    def test_request_event_assets_are_sequence_scoped_and_legacy_names_restore(self):
        self.start_v2()
        record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh
        )
        assets = self.gh.releases[self.intent_tag]
        self.assertIn("request-event-00000001.json", assets)
        # Existing Releases created before the sequence-scoped naming change
        # remain readable; the payload and independent anchor are unchanged.
        assets["request-req-1.json"] = assets.pop("request-event-00000001.json")
        events = restore_task_request_events(
            "Metallianoru/scripts", "EXP-42", runner=self.gh
        )
        self.assertEqual(events, [
            {"request_id": "req-1", "service": "yandex_wordstat", "requested_at": 1700000001.0},
        ])

    def test_request_event_retry_is_idempotent_under_hash_chain(self):
        self.start_v2()
        record_v2_task_request_event("Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh)
        with self.assertRaisesRegex(RuntimeError, "reservation already exists"):
            record_v2_task_request_event("Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh)
        self.assertEqual(len([name for name in self.gh.releases[self.intent_tag] if name.startswith("request-")]), 1)
    def test_request_event_requires_existing_intent_marker(self):
        with self.assertRaisesRegex(RuntimeError, "before the task intent marker"):
            record_v2_task_request_event(
                "Metallianoru/scripts", "EXP-42", "req-1", 1700000001.0, runner=self.gh
            )

    def test_task_result_release_rejects_unexpected_assets_on_restore(self):
        self.start_v2()
        stage_v2_task_result("Metallianoru/scripts", "EXP-42", self.source, self.gh)
        self.gh.releases[self.result_tag]["unrelated.bin"] = b"unexpected"
        with self.assertRaisesRegex(RuntimeError, "blocked_result_inventory"):
            restore_task_result(
                "Metallianoru/scripts", "EXP-42", self.root / "restored", self.gh
            )

    def test_task_result_release_rejects_unexpected_assets_before_stage_retry(self):
        self.start_v2()
        stage_v2_task_result("Metallianoru/scripts", "EXP-42", self.source, self.gh)
        self.gh.releases[self.result_tag]["unrelated.bin"] = b"unexpected"
        with self.assertRaisesRegex(RuntimeError, "unexpected partition asset set"):
            stage_v2_task_result("Metallianoru/scripts", "EXP-42", self.source, self.gh)

    def test_invalid_task_id_rejected(self):
        with self.assertRaises(ValueError):
            stage_v2_task_result("Metallianoru/scripts", "../EXP-42", self.source, self.gh)



    def test_ambiguous_legacy_task_tag_is_rejected_before_release_creation(self):
        with self.assertRaisesRegex(TaskAttemptInProgressError, "collision-free V2"):
            mark_task_attempt_started(
                "Metallianoru/scripts", "INTENT-EXP-42", self.gh
            )
        self.assertNotIn(
            "wordstat-TASK-INTENT-INTENT-EXP-42", self.gh.releases
        )

    def test_v2_result_staging_and_restore_require_verified_request_anchor(self):
        provenance = {
            "region_id": "225",
            "collected_at": "2026-12-30T12:00:00+00:00",
            "source_file": "wordstat-task-EXP-42.csv",
        }
        intent = mark_v2_task_attempt_started(
            "Metallianoru/scripts", "EXP-42", self.gh,
            provenance=provenance,
        )
        record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-v2-1", 1700000001.0,
            runner=self.gh, owner_token=intent["owner_token"],
        )
        staged = stage_v2_task_result(
            "Metallianoru/scripts", "EXP-42", self.source, self.gh,
            owner_token=intent["owner_token"],
        )
        self.assertEqual(staged["namespace"], "v2")
        restored = restore_task_result(
            "Metallianoru/scripts", "EXP-42", self.root / "v2-restored", self.gh
        )
        self.assertEqual(restored.read_bytes(), self.source.read_bytes())

    def test_v2_request_reservation_is_anchored_before_return(self):
        provenance = {
            "region_id": "225",
            "collected_at": "2026-12-30T12:00:00+00:00",
            "source_file": "wordstat-task-EXP-42.csv",
        }
        intent = mark_v2_task_attempt_started(
            "Metallianoru/scripts", "EXP-42", self.gh,
            provenance=provenance,
        )
        reserved = record_v2_task_request_event(
            "Metallianoru/scripts", "EXP-42", "req-v2-1", 1700000001.0,
            runner=self.gh, owner_token=intent["owner_token"],
        )
        self.assertEqual(reserved["namespace"], "v2")
        self.assertEqual(reserved["sequence"], 1)
        tag = "wordstat-" + intent["intent_run_id"]
        self.assertIn("request-event-00000001.json", self.gh.releases[tag])
        self.assertIn("ledger-checkpoint-00000001.json", self.gh.releases[tag])
        anchor_tag = "wordstat-ledger-anchors-" + hashlib.sha256(
            b"EXP-42"
        ).hexdigest()[:32]
        self.assertEqual(len(self.gh.releases[anchor_tag]), 1)

    def test_v2_intent_publisher_uses_collision_free_tag_and_schema_v4(self):
        provenance = {
            "region_id": "225",
            "collected_at": "2026-12-30T12:00:00+00:00",
            "source_file": "wordstat-task-EXP-42.csv",
        }
        result = mark_v2_task_attempt_started(
            "Metallianoru/scripts", "EXP-42", self.gh,
            provenance=provenance,
        )
        self.assertEqual(result["namespace"], "v2")
        tag = "wordstat-" + result["intent_run_id"]
        marker = json.loads(
            self.gh.releases[tag]["wordstat-task-EXP-42.intent.json"]
        )
        self.assertEqual(marker["schema_version"], 4)
        self.assertEqual(marker["namespace_version"], 2)
        self.assertEqual(marker["task_id"], "EXP-42")
        self.assertEqual(marker["provenance"], provenance)
        self.assertEqual(
            len([name for name in self.gh.releases[tag] if name.endswith(".json")]),
            2,
        )

if __name__ == "__main__":
    unittest.main()
