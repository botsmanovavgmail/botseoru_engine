"""Pure V2 request-ledger / independent-anchor reconciliation contract.

The caller must first select and validate a V2 intent marker from a complete
repository inventory, then read the ledger from that exact intent Release and
the anchors from the independent anchor Release. This module performs no I/O
and never repairs or publishes either chain.
"""
from __future__ import annotations

import hashlib
import json
import re

from scripts.storage.task_release_namespace import validate_task_id

_HASH = re.compile(r"^[0-9a-f]{64}$")
_ZERO_HASH = "0" * 64
_NAMESPACE_VERSION = 2


def _digest(payload: dict) -> str:
    raw = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def reconcile_v2_ledger_and_anchors(
    task_id: str,
    ledger_events: list[dict],
    anchors: list[dict],
    *,
    namespace_version: int,
) -> dict:
    """Compare every event with its independent anchor; return a safe next state.

    A ledger-ahead anchor prefix is reported as repairable only when every
    existing anchor exactly commits to the corresponding event. The caller
    may then use the existing append-only anchor API, but must re-read both
    chains and validate again before allowing an HTTP request. This function
    itself never mutates storage.
    """
    validate_task_id(task_id)
    if type(namespace_version) is not int or namespace_version != _NAMESPACE_VERSION:
        raise ValueError("request ledger reconciliation requires V2 namespace version 2")
    if not isinstance(ledger_events, list) or not isinstance(anchors, list):
        raise ValueError("ledger events and anchors must be lists")

    previous_event_hash = _ZERO_HASH
    normalized_events = []
    for expected_sequence, event in enumerate(ledger_events, 1):
        if not isinstance(event, dict):
            raise ValueError("malformed request ledger event")
        if (
            type(event.get("sequence")) is not int
            or event["sequence"] != expected_sequence
            or event.get("task_id") != task_id
            or not isinstance(event.get("previous_event_hash"), str)
            or _HASH.fullmatch(event["previous_event_hash"]) is None
            or event["previous_event_hash"] != previous_event_hash
            or not isinstance(event.get("event_hash"), str)
            or _HASH.fullmatch(event["event_hash"]) is None
        ):
            raise ValueError(f"request ledger chain is invalid at sequence {expected_sequence}")
        body = {key: value for key, value in event.items() if key != "event_hash"}
        if _digest(body) != event["event_hash"]:
            raise ValueError(f"request ledger event checksum mismatch at sequence {expected_sequence}")
        previous_event_hash = event["event_hash"]
        normalized_events.append(event)

    previous_anchor_hash = _ZERO_HASH
    normalized_anchors = []
    for expected_sequence, anchor in enumerate(anchors, 1):
        if not isinstance(anchor, dict):
            raise ValueError("malformed independent request anchor")
        required = {
            "schema_version", "task_id", "sequence", "event_hash",
            "previous_anchor_hash", "anchor_hash",
        }
        if (
            set(anchor) != required
            or type(anchor.get("schema_version")) is not int
            or anchor["schema_version"] != 1
            or anchor.get("task_id") != task_id
            or type(anchor.get("sequence")) is not int
            or anchor["sequence"] != expected_sequence
            or not isinstance(anchor.get("event_hash"), str)
            or _HASH.fullmatch(anchor["event_hash"]) is None
            or anchor.get("previous_anchor_hash") != previous_anchor_hash
            or not isinstance(anchor.get("anchor_hash"), str)
            or _HASH.fullmatch(anchor["anchor_hash"]) is None
        ):
            raise ValueError(f"independent anchor chain is invalid at sequence {expected_sequence}")
        body = {key: value for key, value in anchor.items() if key != "anchor_hash"}
        if _digest(body) != anchor["anchor_hash"]:
            raise ValueError(f"independent anchor checksum mismatch at sequence {expected_sequence}")
        previous_anchor_hash = anchor["anchor_hash"]
        normalized_anchors.append(anchor)

    common = min(len(normalized_events), len(normalized_anchors))
    for index in range(common):
        if normalized_anchors[index]["event_hash"] != normalized_events[index]["event_hash"]:
            return {
                "status": "diverged",
                "task_id": task_id,
                "namespace_version": _NAMESPACE_VERSION,
                "first_mismatch_sequence": index + 1,
                "ledger_sequence": len(normalized_events),
                "anchor_sequence": len(normalized_anchors),
            }

    if len(normalized_anchors) > len(normalized_events):
        return {
            "status": "anchor_ahead_blocked",
            "task_id": task_id,
            "namespace_version": _NAMESPACE_VERSION,
            "ledger_sequence": len(normalized_events),
            "anchor_sequence": len(normalized_anchors),
        }
    if len(normalized_events) > len(normalized_anchors):
        return {
            "status": "ledger_ahead_anchor_append_required",
            "task_id": task_id,
            "namespace_version": _NAMESPACE_VERSION,
            "ledger_sequence": len(normalized_events),
            "anchor_sequence": len(normalized_anchors),
            "next_anchor_sequence": len(normalized_anchors) + 1,
        }
    return {
        "status": "matched",
        "task_id": task_id,
        "namespace_version": _NAMESPACE_VERSION,
        "ledger_sequence": len(normalized_events),
        "anchor_sequence": len(normalized_anchors),
        "head_event_hash": previous_event_hash,
        "head_anchor_hash": previous_anchor_hash,
    }
