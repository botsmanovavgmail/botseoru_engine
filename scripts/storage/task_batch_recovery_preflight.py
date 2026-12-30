"""Read-only batch preflight for durable task results and partition orphans.

This module coordinates the existing strict V2/legacy inspectors. It does not
restore files, publish Releases, authorize recollection, or mutate task ledgers.
"""
from __future__ import annotations

import re
import subprocess
from typing import Callable

from scripts.storage.task_recovery import task_collection_run_id
from scripts.storage.task_release_inventory import fetch_task_release_inventory
from scripts.storage.task_release_namespace import resolve_task_namespace_from_inventory
from scripts.storage.task_result_store import (
    inspect_legacy_task_recovery,
    inspect_v2_task_recovery,
)


def inspect_task_batch_recovery(
    repo: str,
    tasks: list[dict] | tuple[dict, ...],
    *,
    runner: Callable | None = None,
) -> dict:
    """Inspect every task against a stable complete inventory; fail closed.

    A verified result produces a task-bound orphan descriptor suitable for
    later partition-corpus validation. An absent task is reported separately;
    this function never authorizes a paid recollection. Any ambiguous,
    incomplete, or unverifiable task blocks the batch descriptor set.
    """
    if not isinstance(tasks, (list, tuple)) or not tasks:
        raise ValueError("tasks must be a non-empty list or tuple")

    task_ids: list[str] = []
    for item in tasks:
        if not isinstance(item, dict) or set(item) != {"task_id"}:
            raise ValueError("each task must contain exactly task_id")
        task_id = item["task_id"]
        if not isinstance(task_id, str) or not task_id:
            raise ValueError("task_id must be a non-empty string")
        task_ids.append(task_id)
    if len(set(task_ids)) != len(task_ids):
        raise ValueError("batch contains duplicate task_id values")

    command_runner = runner or subprocess.run
    inventory_before = fetch_task_release_inventory(repo, runner=command_runner)
    report = {
        "status": "inspecting",
        "repository": repo,
        "inventory_schema_version": inventory_before.get("schema_version"),
        "inventory_release_tag_count": inventory_before.get("release_tag_count"),
        "items": [],
        "allowed_orphans": [],
        "recollection_authorized": False,
        "final_inventory_verified": None,
    }

    if inventory_before.get("read_only") is not True:
        raise RuntimeError("task inventory is not a verified read-only snapshot")
    if inventory_before.get("inventory_status") != "payload_validation_required":
        report["status"] = "blocked_inventory"
        report["error"] = "global task Release inventory is incomplete, ambiguous, or invalid"
        report["items"] = [
            {"task_id": task_id, "status": "not_checked",
             "reason": "global_inventory_gate_failed"}
            for task_id in task_ids
        ]
        return report

    blocked = False
    for task_id in task_ids:
        resolution = resolve_task_namespace_from_inventory(task_id, inventory_before)
        namespace_status = resolution.get("status")
        if namespace_status == "absent_from_complete_inventory":
            # An independent anchor without its intent/result Release is
            # evidence of namespace drift, not proof that no paid attempt ran.
            from scripts.storage.task_request_anchor_store import _read_task_anchors
            anchors = _read_task_anchors(repo, task_id, command_runner)
            if anchors:
                item = {
                    "task_id": task_id,
                    "status": "blocked_orphan_request_anchors",
                    "anchor_sequence": len(anchors),
                    "recollection_authorized": False,
                }
                blocked = True
            else:
                item = {
                    "task_id": task_id,
                    "status": "absent_no_durable_attempt_record",
                    "run_id": task_collection_run_id(task_id),
                    "recollection_authorized": False,
                }
            report["items"].append(item)
            continue

        if namespace_status == "v2_payload_validation_required":
            inspected = inspect_v2_task_recovery(repo, task_id, runner=command_runner)
        elif namespace_status == "legacy_payload_validation_required":
            inspected = inspect_legacy_task_recovery(repo, task_id, runner=command_runner)
        else:
            inspected = {
                "status": "blocked_namespace",
                "namespace_resolution": resolution,
                "recollection_authorized": False,
            }

        if inspected.get("status") != "verified_result_restorable":
            report["items"].append({
                "task_id": task_id,
                "status": "blocked_task_recovery",
                "inspection_status": inspected.get("status"),
                "namespace_resolution": resolution,
                "recollection_authorized": False,
            })
            blocked = True
            continue

        provenance = inspected.get("provenance")
        csv_sha256 = inspected.get("csv_sha256")
        if (
            not isinstance(provenance, dict)
            or set(provenance) != {"region_id", "collected_at", "source_file"}
            or not isinstance(csv_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", csv_sha256) is None
        ):
            report["items"].append({
                "task_id": task_id,
                "status": "blocked_task_provenance",
                "recollection_authorized": False,
            })
            blocked = True
            continue

        run_id = task_collection_run_id(task_id)
        descriptor = {
            "task_id": task_id,
            "run_id": run_id,
            "source_sha256": csv_sha256,
            "region_id": provenance["region_id"],
            "collected_at": provenance["collected_at"],
            "source_file": provenance["source_file"],
        }
        report["allowed_orphans"].append(descriptor)
        report["items"].append({
            "task_id": task_id,
            "status": "verified_result_restorable",
            "namespace": inspected.get("namespace"),
            "run_id": run_id,
            "csv_sha256": csv_sha256,
            "recollection_authorized": False,
        })

    try:
        inventory_after = fetch_task_release_inventory(repo, runner=command_runner)
        if inventory_after != inventory_before:
            report["status"] = "blocked_inventory_drift"
            report["final_inventory_verified"] = False
            report["allowed_orphans"] = []
            report["error"] = "task Release inventory changed during batch preflight"
            return report
        report["final_inventory_verified"] = True
    except Exception as exc:
        report["status"] = "blocked_inventory_check_error"
        report["final_inventory_verified"] = False
        report["allowed_orphans"] = []
        report["error"] = str(exc)
        return report

    if blocked:
        report["status"] = "blocked_task_recovery"
        report["allowed_orphans"] = []
    else:
        report["status"] = "verified"
    return report
