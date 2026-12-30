"""Deterministic task Release namespace identities.

This module is deliberately pure: it does not inspect GitHub or decide that a
legacy Release is safe to restore. Callers must run the complete repository
inventory gate before resolving legacy tags.
"""
from __future__ import annotations

import hashlib
import re

_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_LEGACY_PREFIX = "wordstat-TASK-"
_V2_PREFIX = "wordstat-TASKV2-"


def validate_task_id(task_id: str) -> None:
    """Validate the canonical task identifier grammar."""
    if not isinstance(task_id, str) or _TASK_ID.fullmatch(task_id) is None:
        raise ValueError("task_id contains unsupported characters")


def task_id_digest(task_id: str) -> str:
    """Return the full lowercase SHA-256 digest of a validated task ID."""
    validate_task_id(task_id)
    return hashlib.sha256(task_id.encode("utf-8")).hexdigest()


def legacy_intent_run_id(task_id: str) -> str:
    """Return the historical intent run ID; use for exact legacy lookup only."""
    validate_task_id(task_id)
    return f"TASK-INTENT-{task_id}"


def legacy_result_run_id(task_id: str) -> str:
    """Return the historical result run ID; use for exact legacy lookup only."""
    validate_task_id(task_id)
    return f"TASK-{task_id}"


def v2_intent_run_id(task_id: str) -> str:
    """Return the collision-free V2 intent run ID."""
    return f"TASKV2-INTENT-{task_id_digest(task_id)}"


def v2_result_run_id(task_id: str) -> str:
    """Return the collision-free V2 result run ID."""
    return f"TASKV2-RESULT-{task_id_digest(task_id)}"


def intent_tags(task_id: str) -> dict[str, str]:
    """Return exact legacy and V2 intent tags for a known task."""
    return {
        "legacy": f"wordstat-{legacy_intent_run_id(task_id)}",
        "v2": f"wordstat-{v2_intent_run_id(task_id)}",
    }


def result_tags(task_id: str) -> dict[str, str]:
    """Return exact legacy and V2 result tags for a known task."""
    return {
        "legacy": f"wordstat-{legacy_result_run_id(task_id)}",
        "v2": f"wordstat-{v2_result_run_id(task_id)}",
    }


def legacy_tag_candidates(tag: str) -> list[dict[str, str]]:
    """List every syntactically valid role interpretation of a legacy tag.

    This is only a collision detector. A candidate is not proof of the
    Release's role; role-specific asset and payload verification is still
    required, and ambiguous tags must be blocked before any restore.
    """
    if not isinstance(tag, str) or not tag.startswith(_LEGACY_PREFIX):
        return []
    suffix = tag[len(_LEGACY_PREFIX):]
    candidates: list[dict[str, str]] = []

    if suffix.startswith("INTENT-"):
        intent_task_id = suffix[len("INTENT-"):]
        if _TASK_ID.fullmatch(intent_task_id):
            candidates.append({"role": "intent", "task_id": intent_task_id})
        result_task_id = suffix
        if _TASK_ID.fullmatch(result_task_id):
            candidates.append({"role": "result", "task_id": result_task_id})
    elif _TASK_ID.fullmatch(suffix):
        candidates.append({"role": "result", "task_id": suffix})

    return candidates


def classify_legacy_tag(tag: str) -> dict[str, object]:
    """Classify a legacy tag as absent-from-grammar, unique, or ambiguous."""
    candidates = legacy_tag_candidates(tag)
    if not candidates:
        return {"status": "invalid", "candidates": []}
    if len(candidates) > 1:
        return {"status": "ambiguous", "candidates": candidates}
    return {"status": "unique", "candidates": candidates}


def validate_v2_tag(tag: str, *, role: str, task_id: str) -> None:
    """Require exact V2 tag equality, role separation, and full task digest."""
    validate_task_id(task_id)
    if role == "intent":
        expected = f"wordstat-{v2_intent_run_id(task_id)}"
    elif role == "result":
        expected = f"wordstat-{v2_result_run_id(task_id)}"
    else:
        raise ValueError("role must be 'intent' or 'result'")
    if tag != expected:
        raise ValueError("V2 task Release tag does not match role and task identity")
    digest = tag.rsplit("-", 1)[-1]
    if _SHA256.fullmatch(digest) is None or digest != task_id_digest(task_id):
        raise ValueError("V2 task Release tag digest mismatch")

def resolve_task_namespace_from_inventory(task_id: str, report: dict) -> dict:
    """Resolve candidate tags from a completed inventory report, never payloads.

    This function is intentionally a gate only. It cannot authorize restore,
    collection, takeover, or publication; callers must validate marker/result
    schemas and all request-ledger/anchor bindings independently.
    """
    validate_task_id(task_id)
    if not isinstance(report, dict) or report.get("read_only") is not True:
        raise ValueError("a read-only task Release inventory report is required")
    inventory_status = report.get("inventory_status")
    if inventory_status not in {"payload_validation_required", "blocked"}:
        return {"status": "blocked_inventory", "task_id": task_id}

    digest = task_id_digest(task_id)
    matching_v2 = [
        item for item in report.get("legacy_and_v2_tasks", [])
        if isinstance(item, dict)
        and item.get("namespace") == "v2"
        and item.get("task_id_sha256") == digest
    ]
    matching_legacy = [
        item for item in report.get("legacy_and_v2_tasks", [])
        if isinstance(item, dict)
        and item.get("namespace") == "legacy"
        and item.get("task_id") == task_id
    ]
    ambiguous_legacy = []
    for item in report.get("ambiguous_legacy_tags", []):
        if not isinstance(item, dict):
            return {"status": "blocked_inventory", "task_id": task_id}
        candidates = item.get("candidates")
        if not isinstance(candidates, list):
            return {"status": "blocked_inventory", "task_id": task_id}
        if any(
            isinstance(candidate, dict) and candidate.get("task_id") == task_id
            for candidate in candidates
        ):
            ambiguous_legacy.append(item.get("tag"))

    if ambiguous_legacy:
        return {
            "status": "ambiguous_legacy_namespace",
            "task_id": task_id,
            "ambiguous_tags": sorted(tag for tag in ambiguous_legacy if isinstance(tag, str)),
        }
    if inventory_status == "blocked":
        # A newly published V2 intent necessarily has no result yet. The
        # complete inventory therefore reports a pending paid attempt as
        # globally blocked; permit only that exact single-task transitional
        # state so its owner can append the request reservation and later
        # publish the result. Any unrelated blocker still blocks the gate.
        blockers = [
            item for item in report.get("legacy_and_v2_tasks", [])
            if isinstance(item, dict) and (
                item.get("status", "").endswith("without_intent")
                or item.get("status", "").endswith("without_result")
                or item.get("status", "").startswith("duplicate_")
                or item.get("status", "").endswith("no_result")
            )
        ]
        blockers_are_pending_v2 = bool(blockers) and all(
            item.get("namespace") == "v2"
            and item.get("status") == "v2_ambiguous_paid_attempt_no_result"
            and len(item.get("intent_tags", [])) == 1
            and item.get("result_tags") == []
            for item in blockers
        )
        current_task_is_unambiguous = (
            (
                len(matching_v2) == 1
                and matching_v2[0].get("task_id_sha256") == digest
                and matching_v2[0].get("status") in {
                    "v2_ambiguous_paid_attempt_no_result",
                    "v2_pair_requires_payload_validation",
                }
            )
            or (not matching_v2 and not matching_legacy)
        )
        allowed_pending_v2 = (
            blockers_are_pending_v2
            and not report.get("invalid_task_tags")
            and current_task_is_unambiguous
        )
        if not allowed_pending_v2:
            return {"status": "blocked_inventory", "task_id": task_id}
    elif inventory_status != "payload_validation_required":
        return {"status": "blocked_inventory", "task_id": task_id}
    if len(matching_v2) > 1 or len(matching_legacy) > 1:
        return {"status": "duplicate_namespace_records", "task_id": task_id}
    v2 = matching_v2[0] if matching_v2 else None
    legacy = matching_legacy[0] if matching_legacy else None
    if v2 and legacy:
        return {
            "status": "dual_namespace_payloads_must_match",
            "task_id": task_id,
            "v2_intent_tags": v2.get("intent_tags", []),
            "v2_result_tags": v2.get("result_tags", []),
            "legacy_intent_tags": legacy.get("intent_tags", []),
            "legacy_result_tags": legacy.get("result_tags", []),
        }
    if v2:
        return {
            "status": "v2_payload_validation_required",
            "task_id": task_id,
            "intent_tags": v2.get("intent_tags", []),
            "result_tags": v2.get("result_tags", []),
        }
    if legacy:
        return {
            "status": "legacy_payload_validation_required",
            "task_id": task_id,
            "intent_tags": legacy.get("intent_tags", []),
            "result_tags": legacy.get("result_tags", []),
        }
    return {
        "status": "absent_from_complete_inventory",
        "task_id": task_id,
    }

