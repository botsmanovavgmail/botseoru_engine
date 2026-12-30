"""Pure schema and hash-chain primitives for the semantic-expansion queue journal.

This module performs no I/O. Remote append/replay is implemented separately.
"""
from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Iterable

_SCHEMA_VERSION = 1
_ZERO_HASH = "0" * 64
_HASH_RE = re.compile(r"^[0-9a-f]{64}$")
_STREAM_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")
_EVENT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,199}$")
_EVENT_TYPE_RE = re.compile(r"^[a-z][a-z0-9_]{1,79}$")

_EVENT_FIELDS = {
    "schema_version", "stream_id", "sequence", "event_id", "event_type",
    "recorded_at", "payload", "precondition", "previous_event_hash", "event_hash",
}


def canonical_json(value: Any) -> str:
    """Serialize JSON deterministically; reject non-JSON values and NaN."""
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def _hash_body(body: dict) -> str:
    return hashlib.sha256(canonical_json(body).encode("utf-8")).hexdigest()


def build_queue_event(
    *,
    stream_id: str,
    sequence: int,
    event_id: str,
    event_type: str,
    recorded_at: str,
    payload: dict,
    precondition: dict,
    previous_event_hash: str = _ZERO_HASH,
) -> dict:
    """Build and validate one immutable queue event."""
    body = {
        "schema_version": _SCHEMA_VERSION,
        "stream_id": stream_id,
        "sequence": sequence,
        "event_id": event_id,
        "event_type": event_type,
        "recorded_at": recorded_at,
        "payload": payload,
        "precondition": precondition,
        "previous_event_hash": previous_event_hash,
    }
    event = {**body, "event_hash": _hash_body(body)}
    validate_queue_event(event)
    return event


def validate_queue_event(event: dict) -> None:
    """Raise ValueError unless event has the exact supported schema and hash."""
    if not isinstance(event, dict) or set(event) != _EVENT_FIELDS:
        raise ValueError("queue event has missing or unexpected fields")
    if type(event["schema_version"]) is not int or event["schema_version"] != _SCHEMA_VERSION:
        raise ValueError("unsupported queue event schema_version")
    if not isinstance(event["stream_id"], str) or not _STREAM_RE.fullmatch(event["stream_id"]):
        raise ValueError("invalid queue event stream_id")
    if type(event["sequence"]) is not int or event["sequence"] < 1:
        raise ValueError("queue event sequence must be a positive integer")
    if not isinstance(event["event_id"], str) or not _EVENT_ID_RE.fullmatch(event["event_id"]):
        raise ValueError("invalid queue event event_id")
    if not isinstance(event["event_type"], str) or not _EVENT_TYPE_RE.fullmatch(event["event_type"]):
        raise ValueError("invalid queue event event_type")
    if not isinstance(event["recorded_at"], str) or not event["recorded_at"]:
        raise ValueError("queue event recorded_at must be a non-empty string")
    if not isinstance(event["payload"], dict):
        raise ValueError("queue event payload must be an object")
    if not isinstance(event["precondition"], dict):
        raise ValueError("queue event precondition must be an object")
    if not isinstance(event["previous_event_hash"], str) or not _HASH_RE.fullmatch(event["previous_event_hash"]):
        raise ValueError("invalid previous_event_hash")
    if not isinstance(event["event_hash"], str) or not _HASH_RE.fullmatch(event["event_hash"]):
        raise ValueError("invalid event_hash")
    body = {key: value for key, value in event.items() if key != "event_hash"}
    if event["event_hash"] != _hash_body(body):
        raise ValueError("queue event checksum mismatch")


def verify_queue_event_chain(events: Iterable[dict], stream_id: str) -> dict:
    """Verify a complete stream from sequence 1; return its verified head."""
    expected_sequence = 1
    previous_hash = _ZERO_HASH
    head = None
    for event in events:
        validate_queue_event(event)
        if event["stream_id"] != stream_id:
            raise ValueError("queue event belongs to a different stream")
        if event["sequence"] != expected_sequence:
            raise ValueError(
                f"queue event sequence gap: expected {expected_sequence}, "
                f"got {event['sequence']}"
            )
        if event["previous_event_hash"] != previous_hash:
            raise ValueError(f"queue event hash-chain mismatch at sequence {expected_sequence}")
        previous_hash = event["event_hash"]
        head = event
        expected_sequence += 1
    return {
        "stream_id": stream_id,
        "sequence": expected_sequence - 1,
        "event_hash": previous_hash,
        "event_id": head["event_id"] if head else None,
    }


def encode_queue_event(event: dict) -> bytes:
    """Return canonical event bytes with one trailing newline for Release assets."""
    validate_queue_event(event)
    return (canonical_json(event) + "\n").encode("utf-8")


def decode_queue_event(raw: bytes) -> dict:
    """Decode and validate a canonical queue event asset."""
    try:
        event = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("invalid queue event JSON asset") from exc
    validate_queue_event(event)
    if encode_queue_event(event) != raw:
        raise ValueError("queue event asset is not canonically encoded")
    return event
