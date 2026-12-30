from __future__ import annotations

import copy
import unittest

from scripts.storage.queue_journal_schema import (
    build_queue_event,
    decode_queue_event,
    encode_queue_event,
    verify_queue_event_chain,
)


class QueueJournalSchemaTests(unittest.TestCase):
    def event(self, sequence=1, previous="0" * 64, event_id=None):
        return build_queue_event(
            stream_id="semantic-expansion-region-225",
            sequence=sequence,
            event_id=event_id or f"enqueue:{sequence}",
            event_type="tasks_enqueued",
            recorded_at="2026-12-20T12:00:00Z",
            payload={"tasks": [{"task_id": "EXP-1", "status": "pending"}]},
            precondition={"tasks_absent": ["EXP-1"]},
            previous_event_hash=previous,
        )

    def test_build_encode_decode_round_trip(self):
        event = self.event()
        raw = encode_queue_event(event)
        self.assertEqual(decode_queue_event(raw), event)
        self.assertTrue(raw.endswith(b"\n"))

    def test_chain_verifies_and_returns_head(self):
        first = self.event()
        second = self.event(2, first["event_hash"])
        head = verify_queue_event_chain([first, second], first["stream_id"])
        self.assertEqual(head["sequence"], 2)
        self.assertEqual(head["event_hash"], second["event_hash"])

    def test_sequence_gap_fails_closed(self):
        first = self.event()
        third = self.event(3, first["event_hash"])
        with self.assertRaisesRegex(ValueError, "sequence gap"):
            verify_queue_event_chain([first, third], first["stream_id"])

    def test_tampered_payload_fails_checksum(self):
        event = self.event()
        tampered = copy.deepcopy(event)
        tampered["payload"]["tasks"][0]["status"] = "collected"
        with self.assertRaisesRegex(ValueError, "checksum"):
            verify_queue_event_chain([tampered], event["stream_id"])

    def test_wrong_previous_hash_fails_chain(self):
        first = self.event()
        second = self.event(2, "f" * 64)
        with self.assertRaisesRegex(ValueError, "hash-chain"):
            verify_queue_event_chain([first, second], first["stream_id"])

    def test_noncanonical_asset_fails(self):
        event = self.event()
        raw = encode_queue_event(event).replace(b'"sequence":1', b'"sequence": 1')
        with self.assertRaisesRegex(ValueError, "canonically encoded"):
            decode_queue_event(raw)

    def test_non_json_numbers_are_rejected(self):
        with self.assertRaises(ValueError):
            self.event_payload_nan()

    def event_payload_nan(self):
        return build_queue_event(
            stream_id="semantic-expansion-region-225",
            sequence=1,
            event_id="bad-nan",
            event_type="tasks_enqueued",
            recorded_at="2026-12-20T12:00:00Z",
            payload={"value": float("nan")},
            precondition={},
        )


if __name__ == "__main__":
    unittest.main()
