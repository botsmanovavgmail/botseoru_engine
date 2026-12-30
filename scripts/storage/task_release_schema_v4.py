"""Strict payload contracts for collision-free task Release namespace v2.

Pure validation/builders only. This module does not read GitHub, select a
namespace, restore a task, or authorize a paid collection attempt.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime

from common.config import canonical_region_id
from scripts.storage.task_release_namespace import validate_task_id

_NAMESPACE_VERSION = 2
_INTENT_SCHEMA_VERSION = 4
_RESULT_BINDING_SCHEMA_VERSION = 4
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_OWNER_TOKEN = re.compile(r"^[0-9a-f]{32}$")


def _canonical_digest(payload: dict) -> str:
    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _validate_provenance(value: object, task_id: str) -> dict:
    if not isinstance(value, dict) or set(value) != {
        "region_id", "collected_at", "source_file"
    }:
        raise ValueError(f"V2 task provenance is missing or malformed for {task_id}")
    region_id = value.get("region_id")
    collected_at = value.get("collected_at")
    source_file = value.get("source_file")
    if (
        not isinstance(region_id, str)
        or not region_id.strip()
        or canonical_region_id(region_id) != region_id
    ):
        raise ValueError(f"V2 task provenance region_id is invalid for {task_id}")
    if not isinstance(collected_at, str) or not collected_at.strip():
        raise ValueError(f"V2 task provenance collected_at is invalid for {task_id}")
    try:
        parsed = datetime.fromisoformat(collected_at.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"V2 task provenance collected_at is not ISO-8601 for {task_id}"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(
            f"V2 task provenance collected_at must include a timezone for {task_id}"
        )
    expected_file = f"wordstat-task-{task_id}.csv"
    if source_file != expected_file:
        raise ValueError(
            f"V2 task provenance source_file is not canonical for {task_id}"
        )
    return {
        "region_id": region_id,
        "collected_at": collected_at,
        "source_file": source_file,
    }


def build_v2_intent_payload(
    task_id: str, owner_token: str, provenance: dict
) -> dict:
    """Build the exact schema-v4 V2 intent marker; provenance is mandatory."""
    validate_task_id(task_id)
    if not isinstance(owner_token, str) or _OWNER_TOKEN.fullmatch(owner_token) is None:
        raise ValueError("owner_token must be 32 lowercase hexadecimal characters")
    return {
        "schema_version": _INTENT_SCHEMA_VERSION,
        "namespace_version": _NAMESPACE_VERSION,
        "task_id": task_id,
        "state": "paid_attempt_started",
        "owner_token": owner_token,
        "provenance": _validate_provenance(provenance, task_id),
    }


def validate_v2_intent_payload(payload: object, task_id: str) -> dict:
    """Validate exact schema-v4 fields and return a normalized copy."""
    validate_task_id(task_id)
    expected = {
        "schema_version", "namespace_version", "task_id", "state",
        "owner_token", "provenance",
    }
    if not isinstance(payload, dict) or set(payload) != expected:
        raise ValueError("V2 task intent marker schema mismatch")
    if (
        type(payload.get("schema_version")) is not int
        or payload["schema_version"] != _INTENT_SCHEMA_VERSION
        or type(payload.get("namespace_version")) is not int
        or payload["namespace_version"] != _NAMESPACE_VERSION
        or payload.get("task_id") != task_id
        or payload.get("state") != "paid_attempt_started"
        or not isinstance(payload.get("owner_token"), str)
        or _OWNER_TOKEN.fullmatch(payload["owner_token"]) is None
    ):
        raise ValueError("V2 task intent marker identity or state mismatch")
    return build_v2_intent_payload(
        task_id, payload["owner_token"], payload["provenance"]
    )


def build_v2_result_binding_payload(
    task_id: str, csv_bytes: bytes, provenance: dict
) -> dict:
    """Bind exact CSV bytes and provenance to V2 namespace version 2."""
    validate_task_id(task_id)
    if not isinstance(csv_bytes, bytes) or not csv_bytes:
        raise ValueError("V2 task result must contain non-empty CSV bytes")
    normalized_provenance = _validate_provenance(provenance, task_id)
    body = {
        "schema_version": _RESULT_BINDING_SCHEMA_VERSION,
        "namespace_version": _NAMESPACE_VERSION,
        "task_id": task_id,
        "file": f"wordstat-task-{task_id}.csv",
        "size_bytes": len(csv_bytes),
        "csv_sha256": hashlib.sha256(csv_bytes).hexdigest(),
        "provenance": normalized_provenance,
        "provenance_sha256": _canonical_digest(normalized_provenance),
    }
    return {**body, "binding_sha256": _canonical_digest(body)}


def validate_v2_result_binding_payload(
    payload: object, task_id: str, csv_bytes: bytes, provenance: dict
) -> dict:
    """Validate V2 binding against caller identity, bytes, and provenance."""
    validate_task_id(task_id)
    if not isinstance(payload, dict):
        raise ValueError("V2 task result binding is malformed")
    expected = {
        "schema_version", "namespace_version", "task_id", "file",
        "size_bytes", "csv_sha256", "provenance", "provenance_sha256",
        "binding_sha256",
    }
    if set(payload) != expected:
        raise ValueError("V2 task result binding schema mismatch")
    expected_payload = build_v2_result_binding_payload(
        task_id, csv_bytes, provenance
    )
    if payload != expected_payload:
        raise ValueError(
            "V2 task result binding does not match namespace, identity, "
            "provenance, or exact CSV bytes"
        )
    for field in ("csv_sha256", "provenance_sha256", "binding_sha256"):
        if not isinstance(payload.get(field), str) or _SHA256.fullmatch(
            payload[field]
        ) is None:
            raise ValueError(f"V2 task result binding {field} is malformed")
    return expected_payload
