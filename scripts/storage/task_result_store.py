"""Per-task intent markers and durable result staging in GitHub Releases.

A verified intent marker is written before the paid Wordstat call. If a later
runner finds an intent marker but no result, it must stop for manual recovery:
it cannot know whether the paid request completed before the runner failed.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import subprocess
import tempfile
import secrets
import stat
from datetime import datetime
from pathlib import Path

from common.config import canonical_region_id

from scripts.storage.task_request_anchor_store import (
    record_task_request_anchor,
    verify_task_request_anchor,
)

from scripts.storage.github_release_store import (
    _asset_names,
    _run,
    download_partition,
    download_release_asset_by_id,
    upload_partition,
)

_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")


class TaskAttemptInProgressError(RuntimeError):
    """A paid task was started, but its durable result is not available."""


# Process-local capability cache: legacy in-process callers may omit the
# explicit token only after this process successfully acquired the intent.
# It is never persisted and cannot authorize a different runner/process.
_LOCAL_TASK_OWNER_TOKENS: dict[tuple[str, str], tuple[int, str]] = {}


def _require_task_owner_token(repo: str, task_id: str, owner_token: str | None, purpose: str) -> str:
    cached = _LOCAL_TASK_OWNER_TOKENS.get((repo, task_id))
    token = owner_token if owner_token is not None else (
        cached[1] if cached is not None and cached[0] == os.getpid() else None
    )
    if not isinstance(token, str) or re.fullmatch(r"[0-9a-f]{32}", token) is None:
        if purpose == "result staging":
            raise RuntimeError("task result cannot be staged before its paid-attempt marker by this process owner")
        raise RuntimeError("cannot record an API request before the task intent marker owned by this process")
    return token


def _validate_task_id(task_id: str) -> None:
    if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
        raise ValueError("task_id contains unsupported characters")


def _intent_run_id(task_id: str) -> str:
    return f"TASK-INTENT-{task_id}"


def _result_run_id(task_id: str) -> str:
    return f"TASK-{task_id}"


def _verify_intent_for_ledger_run_id(
    repo: str, task_id: str, run_id: str, destination_dir: str | Path, runner,
    *, expected_asset_identities: list[dict] | None = None,
) -> Path:
    """Verify the marker for an explicitly selected ledger Release run ID.

    The default legacy path is intentionally not inferred here. V2 is accepted
    only for the exact collision-free tag and schema-v4 marker. This helper
    validates one payload; it does not establish repository-wide inventory
    completeness or authorize collection/publication.
    """
    from scripts.storage.task_release_namespace import (
        legacy_intent_run_id, validate_v2_tag, v2_intent_run_id,
    )
    if run_id == legacy_intent_run_id(task_id):
        return _verify_intent(repo, task_id, destination_dir, runner=runner)
    if run_id != v2_intent_run_id(task_id):
        raise RuntimeError("intent run ID is not an exact supported namespace for this task")
    tag = f"wordstat-{run_id}"
    validate_v2_tag(tag, role="intent", task_id=task_id)
    if runner is None:
        path = download_partition(
            repo, run_id, destination_dir, allow_additional_assets=True,
            expected_asset_identities=expected_asset_identities,
        )
    else:
        path = download_partition(
            repo, run_id, destination_dir, runner=runner, allow_additional_assets=True,
            expected_asset_identities=expected_asset_identities,
        )
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"V2 task intent marker is invalid for {task_id}") from exc
    from scripts.storage.task_release_schema_v4 import validate_v2_intent_payload
    validate_v2_intent_payload(payload, task_id)
    return path


def _inventory_asset_identities(inventory: dict, tag: str, names: set[str]) -> list[dict]:
    """Select exact asset identities from a previously verified full inventory."""
    identities = inventory.get("release_identities") if isinstance(inventory, dict) else None
    if not isinstance(identities, list):
        raise RuntimeError("Task Release inventory has no identity snapshot")
    matches = [item for item in identities if isinstance(item, dict) and item.get("tag") == tag]
    if len(matches) != 1 or not isinstance(matches[0].get("assets"), list):
        raise RuntimeError(f"Task Release asset identity snapshot is missing or duplicated: {tag}")
    selected = [
        asset for asset in matches[0]["assets"]
        if isinstance(asset, dict) and asset.get("name") in names
    ]
    if {asset.get("name") for asset in selected} != names or len(selected) != len(names):
        raise RuntimeError(f"Task Release asset identity snapshot does not match expected files: {tag}")
    return selected


def _result_binding_name(task_id: str) -> str:
    return f"wordstat-task-{task_id}.result-binding.json"


def _verify_task_result_inventory(repo: str, task_id: str, runner, *,
                                  allow_partial: bool = False,
                                  require_binding: bool = False) -> set[str] | None:
    """Validate the closed task-result asset inventory."""
    tag = f"wordstat-{_result_run_id(task_id)}"
    names = _asset_names(repo, tag, runner)
    if names is None:
        return None
    pair = {f"wordstat-task-{task_id}.csv",
            f"wordstat-task-{task_id}.csv.manifest.json"}
    binding = _result_binding_name(task_id)
    expected = pair | ({binding} if require_binding else set())
    permitted = pair | {binding}
    valid = names.issubset(permitted) if allow_partial else names == expected
    if not valid:
        raise RuntimeError(f"unexpected or incomplete asset inventory in task result Release for {task_id}")
    return names


def _result_binding_payload(task_id: str, csv_bytes: bytes, provenance: dict) -> dict:
    body = {
        "schema_version": 1,
        "task_id": task_id,
        "file": f"wordstat-task-{task_id}.csv",
        "size_bytes": len(csv_bytes),
        "csv_sha256": hashlib.sha256(csv_bytes).hexdigest(),
        "provenance": provenance,
        "provenance_sha256": _canonical_digest(provenance),
    }
    return {**body, "binding_sha256": _canonical_digest(body)}


def _publish_result_binding(repo: str, task_id: str, payload: dict, runner) -> None:
    tag, name = f"wordstat-{_result_run_id(task_id)}", _result_binding_name(task_id)
    with tempfile.TemporaryDirectory(prefix="wordstat-result-binding-") as directory:
        root = Path(directory)
        local = root / name
        local.write_text(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
        existing = _asset_names(repo, tag, runner)
        if existing is None:
            raise RuntimeError("task result Release disappeared before provenance binding")
        if name not in existing:
            _run(["gh", "release", "upload", tag, str(local), "--repo", repo], runner)
        verify = root / "verify"
        _run(["gh", "release", "download", tag, "--repo", repo, "--pattern", name, "--dir", str(verify)], runner)
        remote_path = verify / name
        if not remote_path.is_file() or remote_path.is_symlink():
            raise RuntimeError("task result provenance binding could not be read back")
        try:
            remote = json.loads(remote_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError("task result provenance binding is invalid") from exc
        if remote != payload:
            raise RuntimeError("immutable task result provenance binding conflicts with local result")
        if _asset_names(repo, tag, runner) != {
            f"wordstat-task-{task_id}.csv",
            f"wordstat-task-{task_id}.csv.manifest.json", name,
        }:
            raise RuntimeError("task result Release inventory changed during provenance binding")


def _verify_result_binding(repo: str, task_id: str, csv_path: Path,
                           provenance: dict, runner) -> None:
    tag, name = f"wordstat-{_result_run_id(task_id)}", _result_binding_name(task_id)
    with tempfile.TemporaryDirectory(prefix="wordstat-result-binding-check-") as directory:
        root = Path(directory)
        _run(["gh", "release", "download", tag, "--repo", repo,
              "--pattern", name, "--dir", str(root)], runner)
        path = root / name
        if not path.is_file() or path.is_symlink():
            raise RuntimeError("task result provenance binding is missing or unsafe")
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError("task result provenance binding is invalid") from exc
    if not isinstance(payload, dict) or set(payload) != {
        "schema_version", "task_id", "file", "size_bytes", "csv_sha256",
        "provenance", "provenance_sha256", "binding_sha256",
    }:
        raise RuntimeError("task result provenance binding schema mismatch")
    body = {key: value for key, value in payload.items() if key != "binding_sha256"}
    if ((
            type(payload.get("schema_version")) is not int
            or payload.get("schema_version") != 1
            or payload.get("task_id") != task_id
            or payload.get("file") != csv_path.name
            or type(payload.get("size_bytes")) is not int
            or payload.get("size_bytes") != csv_path.stat().st_size
            or not isinstance(payload.get("csv_sha256"), str)
            or re.fullmatch(r"[0-9a-f]{64}", payload["csv_sha256"]) is None
            or payload.get("csv_sha256") != hashlib.sha256(csv_path.read_bytes()).hexdigest()
            or payload.get("provenance") != provenance
            or payload.get("provenance_sha256") != _canonical_digest(provenance)
            or not isinstance(payload.get("binding_sha256"), str)
            or re.fullmatch(r"[0-9a-f]{64}", payload["binding_sha256"]) is None
            or payload.get("binding_sha256") != _canonical_digest(body)
    )):
        raise RuntimeError("task result CSV is not cryptographically bound to its durable provenance")


def _verify_intent(repo: str, task_id: str, destination_dir: str | Path, runner=None) -> Path:
    run_id = _intent_run_id(task_id)
    if runner is None:
        path = download_partition(
            repo, run_id, destination_dir, allow_additional_assets=True,
        )
    else:
        path = download_partition(
            repo, run_id, destination_dir, runner=runner,
            allow_additional_assets=True,
        )
    try:
        actual = json.loads(path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Task intent marker is invalid for {task_id}") from exc
    legacy = {
        "schema_version": 1, "task_id": task_id,
        "state": "paid_attempt_started",
    }
    current = (
        isinstance(actual, dict)
        and set(actual) == {"schema_version", "task_id", "state", "owner_token"}
        and type(actual.get("schema_version")) is int
        and actual["schema_version"] == 2
        and actual.get("task_id") == task_id
        and actual.get("state") == "paid_attempt_started"
        and isinstance(actual.get("owner_token"), str)
        and re.fullmatch(r"[0-9a-f]{32}", actual["owner_token"]) is not None
    )
    provenance = _valid_task_provenance(actual.get("provenance"), task_id) if (
        isinstance(actual, dict) and actual.get("schema_version") == 3
    ) else None
    current_v3 = (
        isinstance(actual, dict)
        and set(actual) == {"schema_version", "task_id", "state", "owner_token", "provenance"}
        and type(actual.get("schema_version")) is int
        and actual["schema_version"] == 3
        and actual.get("task_id") == task_id
        and actual.get("state") == "paid_attempt_started"
        and isinstance(actual.get("owner_token"), str)
        and re.fullmatch(r"[0-9a-f]{32}", actual["owner_token"]) is not None
        and provenance is not None
    )
    if actual != legacy and not current and not current_v3:
        raise RuntimeError(f"Task intent marker content mismatch for {task_id}")
    return path


def _valid_task_provenance(value: object, task_id: str) -> dict:
    if not isinstance(value, dict) or set(value) != {"region_id", "collected_at", "source_file"}:
        raise RuntimeError(f"Task provenance is missing or malformed for {task_id}")
    region_id = value.get("region_id")
    collected_at = value.get("collected_at")
    source_file = value.get("source_file")
    if (not isinstance(region_id, str) or not region_id.strip()
            or canonical_region_id(region_id) != region_id):
        raise RuntimeError(f"Task provenance region_id is invalid for {task_id}")
    if not isinstance(collected_at, str) or not collected_at.strip():
        raise RuntimeError(f"Task provenance collected_at is invalid for {task_id}")
    try:
        parsed = datetime.fromisoformat(collected_at.replace("Z", "+00:00"))
    except ValueError as exc:
        raise RuntimeError(f"Task provenance collected_at is not ISO-8601 for {task_id}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise RuntimeError(f"Task provenance collected_at must include a timezone for {task_id}")
    expected_file = f"wordstat-task-{task_id}.csv"
    if source_file != expected_file:
        raise RuntimeError(f"Task provenance source_file is not canonical for {task_id}")
    return {"region_id": region_id, "collected_at": collected_at, "source_file": source_file}


def restore_task_provenance(repo: str, task_id: str, runner=None) -> dict | None:
    """Return provenance bound to the durable paid-attempt intent, if present."""
    _validate_task_id(task_id)
    with tempfile.TemporaryDirectory(prefix="wordstat-task-provenance-") as directory:
        path = _verify_intent(repo, task_id, directory, runner=runner)
        actual = json.loads(path.read_text(encoding="utf-8"))
    if actual.get("schema_version") != 3:
        return None
    return _valid_task_provenance(actual.get("provenance"), task_id)


def mark_task_attempt_started(
    repo: str, task_id: str, runner=None, *, provenance: dict | None = None
) -> dict:
    """Durably mark a paid attempt, optionally binding partition provenance."""
    _validate_task_id(task_id)
    tag = f"wordstat-{_intent_run_id(task_id)}"
    command_runner = runner or subprocess.run
    # Select the task namespace from the complete Release/ref inventory before
    # creating a legacy intent. A legacy-only asset lookup cannot see a V2
    # intent/result and could otherwise permit a second paid collection.
    from scripts.storage.task_release_inventory import fetch_task_release_inventory
    from scripts.storage.task_release_namespace import (
        classify_legacy_tag, resolve_task_namespace_from_inventory,
    )

    # Reject a legacy tag that is ambiguous by grammar before publishing it.
    # Otherwise the marker itself would create an ambiguous namespace and
    # strand the task after the upload, even though no paid request was made.
    legacy_tag_classification = classify_legacy_tag(tag)
    if legacy_tag_classification.get("status") != "unique":
        raise TaskAttemptInProgressError(
            f"task {task_id} cannot use the legacy intent namespace; "
            "a collision-free V2 intent publisher is required"
        )

    inventory_before = fetch_task_release_inventory(repo, runner=command_runner)
    resolution_before = resolve_task_namespace_from_inventory(task_id, inventory_before)
    if resolution_before.get("status") != "absent_from_complete_inventory":
        raise TaskAttemptInProgressError(
            f"task {task_id} already has or may have a durable namespace; "
            f"refusing a new paid attempt: {resolution_before.get('status')}"
        )
    existing = _asset_names(repo, tag, command_runner)
    if existing is not None:
        raise TaskAttemptInProgressError(
            f"task {task_id} intent appeared during namespace preflight; refusing collection"
        )
    # A unique token makes simultaneous first-time publishers contend on
    # different bytes under the same immutable marker filename. Only the
    # publisher whose bytes win the no-clobber upload can proceed; an
    # identical shared marker must never make two runners believe they own it.
    payload = {
        "schema_version": 2 if provenance is None else 3,
        "task_id": task_id,
        "state": "paid_attempt_started",
        "owner_token": secrets.token_hex(16),
    }
    if provenance is not None:
        payload["provenance"] = _valid_task_provenance(provenance, task_id)
    with tempfile.TemporaryDirectory(prefix="wordstat-task-intent-") as directory:
        marker = Path(directory) / f"wordstat-task-{task_id}.intent.json"
        marker.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
        if existing is not None:
            # Even a partial intent Release may belong to a live publisher.
            # There is no task-wide distributed lease proving that its owner
            # has stopped, so do not repair/take over any existing intent.
            # A complete marker is verified for diagnostics; both complete
            # and partial existing intents require explicit reconciliation.
            if existing == {marker.name, f"{marker.name}.manifest.json"}:
                with tempfile.TemporaryDirectory(prefix="wordstat-task-intent-check-") as check_dir:
                    _verify_intent(repo, task_id, check_dir, runner=runner)
                restore_task_request_events(repo, task_id, runner=runner)
                raise TaskAttemptInProgressError(
                    f"task {task_id} already has a paid-attempt intent; "
                    "automatic takeover is blocked to prevent concurrent duplicate collection"
                )
            raise TaskAttemptInProgressError(
                f"task {task_id} has a partial intent Release; automatic repair/takeover "
                "is blocked until the prior publisher is known to be stopped"
            )

        if runner is None:
            manifest = upload_partition(repo, _intent_run_id(task_id), marker)
        else:
            manifest = upload_partition(repo, _intent_run_id(task_id), marker, runner=runner)
    # Verify the exact marker we just published and re-select the complete
    # namespace before allowing the caller to proceed to the paid HTTP request.
    # This detects concurrent V2/legacy publication during our upload window;
    # GitHub does not provide an atomic inventory+publish+request transaction.
    inventory_after = fetch_task_release_inventory(repo, runner=command_runner)
    resolution_after = resolve_task_namespace_from_inventory(task_id, inventory_after)
    if resolution_after.get("status") != "legacy_payload_validation_required":
        raise TaskAttemptInProgressError(
            f"task {task_id} namespace changed while publishing intent; "
            f"refusing collection: {resolution_after.get('status')}"
        )
    with tempfile.TemporaryDirectory(prefix="wordstat-task-intent-readback-") as check_dir:
        verified_marker = _verify_intent(repo, task_id, check_dir, runner=runner)
        try:
            verified_payload = json.loads(verified_marker.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"published task intent could not be read back for {task_id}") from exc
    if verified_payload != payload:
        raise TaskAttemptInProgressError(
            f"task {task_id} intent is owned by a different publisher; refusing collection"
        )
    _LOCAL_TASK_OWNER_TOKENS[(repo, task_id)] = (os.getpid(), payload["owner_token"])
    return {"task_id": task_id, "state": payload["state"], "manifest": manifest, "owner_token": payload["owner_token"]}


def mark_v2_task_attempt_started(
    repo: str, task_id: str, runner=None, *, provenance: dict
) -> dict:
    """Publish and verify a collision-free V2 paid-attempt marker.

    This is a marker-only primitive: callers must not issue HTTP until this
    function returns successfully and a V2 request reservation is durably
    appended and independently anchored.
    """
    _validate_task_id(task_id)
    from scripts.storage.task_release_inventory import fetch_task_release_inventory
    from scripts.storage.task_release_namespace import (
        resolve_task_namespace_from_inventory, v2_intent_run_id,
    )
    from scripts.storage.task_release_schema_v4 import build_v2_intent_payload

    command_runner = runner or subprocess.run
    run_id = v2_intent_run_id(task_id)
    tag = f"wordstat-{run_id}"
    marker_name = f"wordstat-task-{task_id}.intent.json"

    inventory_before = fetch_task_release_inventory(repo, runner=command_runner)
    resolution_before = resolve_task_namespace_from_inventory(task_id, inventory_before)
    if resolution_before.get("status") != "absent_from_complete_inventory":
        raise TaskAttemptInProgressError(
            f"task {task_id} already has or may have a durable namespace; "
            f"refusing a new V2 paid attempt: {resolution_before.get('status')}"
        )
    if _asset_names(repo, tag, command_runner) is not None:
        raise TaskAttemptInProgressError(
            f"V2 task intent appeared during namespace preflight for {task_id}"
        )

    owner_token = secrets.token_hex(16)
    payload = build_v2_intent_payload(task_id, owner_token, provenance)
    with tempfile.TemporaryDirectory(prefix="wordstat-v2-intent-") as directory:
        marker = Path(directory) / marker_name
        marker.write_text(
            json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        manifest = upload_partition(repo, run_id, marker, runner=command_runner)

    inventory_after = fetch_task_release_inventory(repo, runner=command_runner)
    resolution_after = resolve_task_namespace_from_inventory(task_id, inventory_after)
    if (
        resolution_after.get("status") != "v2_payload_validation_required"
        or resolution_after.get("intent_tags") != [tag]
        or resolution_after.get("result_tags") != []
    ):
        raise TaskAttemptInProgressError(
            f"V2 task namespace changed while publishing intent for {task_id}; "
            f"refusing collection: {resolution_after.get('status')}"
        )
    with tempfile.TemporaryDirectory(prefix="wordstat-v2-intent-readback-") as directory:
        verified = _verify_intent_for_ledger_run_id(
            repo, task_id, run_id, Path(directory) / "intent", command_runner,
            expected_asset_identities=_inventory_asset_identities(
                inventory_after, tag,
                {marker_name, f"{marker_name}.manifest.json"},
            ),
        )
        readback = json.loads(verified.read_text(encoding="utf-8"))
    if readback != payload:
        raise TaskAttemptInProgressError(
            f"V2 task intent is owned by a different publisher for {task_id}"
        )
    _LOCAL_TASK_OWNER_TOKENS[(repo, task_id)] = (os.getpid(), owner_token)
    return {
        "task_id": task_id,
        "state": payload["state"],
        "namespace": "v2",
        "intent_run_id": run_id,
        "manifest": manifest,
        "owner_token": owner_token,
    }


def stage_v2_task_result(
    repo: str, task_id: str, result_file: str | Path, runner=None, *,
    owner_token: str | None = None,
) -> dict:
    """Publish a V2 result CSV and schema-v4 binding for its verified owner."""
    _validate_task_id(task_id)
    source = Path(result_file)
    if not source.is_file() or source.is_symlink() or source.stat().st_size == 0:
        raise ValueError("task result must be a non-empty existing regular file")
    from scripts.storage.task_release_inventory import fetch_task_release_inventory
    from scripts.storage.task_release_namespace import (
        resolve_task_namespace_from_inventory, v2_intent_run_id, v2_result_run_id,
    )
    from scripts.storage.task_release_schema_v4 import build_v2_result_binding_payload

    command_runner = runner or subprocess.run
    inventory = fetch_task_release_inventory(repo, runner=command_runner)
    resolution = resolve_task_namespace_from_inventory(task_id, inventory)
    intent_run_id = v2_intent_run_id(task_id)
    result_run_id = v2_result_run_id(task_id)
    intent_tag = f"wordstat-{intent_run_id}"
    result_tag = f"wordstat-{result_run_id}"
    if resolution.get("status") == "absent_from_complete_inventory":
        raise RuntimeError("task result cannot be staged before its paid-attempt marker")
    if (
        resolution.get("status") != "v2_payload_validation_required"
        or resolution.get("intent_tags") != [intent_tag]
        or resolution.get("result_tags") not in ([], [result_tag])
    ):
        raise RuntimeError(
            f"V2 task namespace is not uniquely verified for result staging: "
            f"{resolution.get('status')}"
        )

    marker_name = f"wordstat-task-{task_id}.intent.json"
    with tempfile.TemporaryDirectory(prefix="wordstat-v2-stage-owner-") as directory:
        marker = _verify_intent_for_ledger_run_id(
            repo, task_id, intent_run_id, Path(directory) / "intent", command_runner,
            expected_asset_identities=_inventory_asset_identities(
                inventory, intent_tag,
                {marker_name, f"{marker_name}.manifest.json"},
            ),
        )
        intent_payload = json.loads(marker.read_text(encoding="utf-8"))
    owner_token = _require_task_owner_token(
        repo, task_id, owner_token, "result staging",
    )
    if intent_payload.get("owner_token") != owner_token:
        raise RuntimeError(f"V2 task intent owner token mismatch for {task_id}; refusing result staging")
    provenance = intent_payload["provenance"]
    canonical_name = f"wordstat-task-{task_id}.csv"
    binding_name = _result_binding_name(task_id)
    source_bytes = source.read_bytes()
    if not source_bytes:
        raise ValueError("task result must be a non-empty existing file")
    digest = hashlib.sha256(source_bytes).hexdigest()
    binding = build_v2_result_binding_payload(task_id, source_bytes, provenance)

    with tempfile.TemporaryDirectory(prefix="wordstat-v2-task-stage-") as directory:
        root = Path(directory)
        canonical = root / canonical_name
        canonical.write_bytes(source_bytes)
        if (
            canonical.stat().st_size != len(source_bytes)
            or hashlib.sha256(canonical.read_bytes()).hexdigest() != digest
        ):
            raise RuntimeError("V2 task result staging snapshot failed byte verification")
        # Re-read the owner marker immediately before publishing result bytes.
        with tempfile.TemporaryDirectory(prefix="wordstat-v2-stage-owner-recheck-") as owner_dir:
            owner_marker = _verify_intent_for_ledger_run_id(
                repo, task_id, intent_run_id, Path(owner_dir) / "intent", command_runner,
            )
            owner_payload = json.loads(owner_marker.read_text(encoding="utf-8"))
        if owner_payload != intent_payload or owner_payload.get("owner_token") != owner_token:
            raise RuntimeError(f"V2 task intent owner changed before result publication for {task_id}")
        manifest = upload_partition(
            repo, result_run_id, canonical, runner=command_runner,
            allowed_additional_assets={binding_name},
        )
        result_assets = _asset_names(repo, result_tag, command_runner)
        if result_assets is None:
            raise RuntimeError("V2 task result Release disappeared before binding publication")
        if binding_name not in result_assets:
            binding_path = root / binding_name
            binding_path.write_text(
                json.dumps(binding, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n",
                encoding="utf-8",
            )
            _run(
                ["gh", "release", "upload", result_tag, str(binding_path), "--repo", repo],
                command_runner,
            )
        verify_dir = root / "binding-readback"
        _run(
            ["gh", "release", "download", result_tag, "--repo", repo,
             "--pattern", binding_name, "--dir", str(verify_dir)],
            command_runner,
        )
        remote_binding_path = verify_dir / binding_name
        if not remote_binding_path.is_file() or remote_binding_path.is_symlink():
            raise RuntimeError("V2 task result binding could not be read back")
        remote_binding = json.loads(remote_binding_path.read_text(encoding="utf-8"))
        if remote_binding != binding:
            raise RuntimeError("Immutable V2 task result binding conflicts with local result")

    expected_assets = {
        canonical_name, f"{canonical_name}.manifest.json", binding_name,
    }
    if _asset_names(repo, result_tag, command_runner) != expected_assets:
        raise RuntimeError(f"V2 task result Release inventory is incomplete or unexpected for {task_id}")
    inspected = inspect_v2_task_recovery(repo, task_id, runner=command_runner)
    if (
        inspected.get("status") != "verified_result_restorable"
        or inspected.get("csv_sha256") != digest
        or inspected.get("binding_sha256") != binding["binding_sha256"]
    ):
        raise RuntimeError(
            f"V2 task result failed final recovery verification for {task_id}: "
            f"{inspected.get('status')}"
        )
    return {
        "task_id": task_id,
        "file": canonical_name,
        "size_bytes": len(source_bytes),
        "sha256": digest,
        "namespace": "v2",
        "storage_locator": f"github-release://{result_tag}/{canonical_name}",
        "provenance": provenance,
        "binding_sha256": binding["binding_sha256"],
        "manifest": manifest,
    }


def stage_task_result(
    repo: str, task_id: str, result_file: str | Path, runner=None, *, owner_token: str | None = None
) -> dict:
    """Stage a stable task-keyed result only for the durable intent owner."""
    _validate_task_id(task_id)
    source = Path(result_file)
    if not source.is_file() or source.is_symlink() or source.stat().st_size == 0:
        raise ValueError("task result must be a non-empty existing regular file")
    owner_token = _require_task_owner_token(repo, task_id, owner_token, "result staging")
    command_runner = runner or subprocess.run
    intent_assets = _asset_names(repo, f"wordstat-{_intent_run_id(task_id)}", command_runner)
    if intent_assets is None:
        raise RuntimeError("task result cannot be staged before its paid-attempt marker")
    with tempfile.TemporaryDirectory(prefix="wordstat-task-intent-check-") as directory:
        marker = _verify_intent(repo, task_id, directory, runner=runner)
        try:
            intent_payload = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"task intent owner could not be verified for {task_id}") from exc
    if intent_payload.get("owner_token") != owner_token:
        raise RuntimeError(f"task intent owner token mismatch for {task_id}; refusing result staging")
    provenance = restore_task_provenance(repo, task_id, runner=runner)
    if provenance is None:
        raise RuntimeError("partition-first task result requires schema-v3 durable provenance")
    _verify_task_result_inventory(repo, task_id, command_runner, allow_partial=True)
    canonical_name = f"wordstat-task-{task_id}.csv"
    source_bytes = source.read_bytes()
    if not source_bytes:
        raise ValueError("task result must be a non-empty existing file")
    digest = hashlib.sha256(source_bytes).hexdigest()
    with tempfile.TemporaryDirectory(prefix="wordstat-task-stage-") as directory:
        canonical = Path(directory) / canonical_name
        canonical.write_bytes(source_bytes)
        if (canonical.stat().st_size != len(source_bytes)
                or hashlib.sha256(canonical.read_bytes()).hexdigest() != digest):
            raise RuntimeError("task result staging snapshot failed byte verification")
        # Recheck ownership immediately before publishing result bytes. The
        # immutable intent has no takeover path, but this fences stale callers.
        with tempfile.TemporaryDirectory(prefix="wordstat-task-stage-owner-") as owner_dir:
            owner_marker = _verify_intent(repo, task_id, owner_dir, runner=runner)
            owner_payload = json.loads(owner_marker.read_text(encoding="utf-8"))
        if owner_payload.get("owner_token") != owner_token:
            raise RuntimeError(f"task intent owner changed before result publication for {task_id}")
        manifest = upload_partition(
            repo, _result_run_id(task_id), canonical, runner=command_runner,
            allowed_additional_assets={_result_binding_name(task_id)},
        )
        binding = _result_binding_payload(task_id, source_bytes, provenance)
        _publish_result_binding(repo, task_id, binding, command_runner)
    _verify_task_result_inventory(repo, task_id, command_runner, require_binding=True)
    return {
        "task_id": task_id, "file": canonical_name, "size_bytes": len(source_bytes),
        "sha256": digest,
        "storage_locator": f"github-release://wordstat-{_result_run_id(task_id)}/{canonical_name}",
        "provenance": provenance, "binding_sha256": binding["binding_sha256"],
        "manifest": manifest,
    }


_LEDGER_EVENT_SCHEMA = 2
_MAX_LEDGER_RELEASE_ASSETS = 1000
_ASSETS_PER_REQUEST_EVENT = 2


def _ensure_request_ledger_capacity(asset_count: int) -> None:
    if type(asset_count) is not int or asset_count < 0:
        raise ValueError("asset_count must be a non-negative integer")
    if asset_count + _ASSETS_PER_REQUEST_EVENT > _MAX_LEDGER_RELEASE_ASSETS:
        raise RuntimeError(
            "task request ledger Release has insufficient room for both the next "
            "request event and its checkpoint; refusing before any paid HTTP call"
        )


def _canonical_digest(payload: dict) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()

def _checkpoint_name(sequence: int) -> str:
    return f"ledger-checkpoint-{sequence:08d}.json"


def _request_event_name(sequence: int) -> str:
    """Use sequence-scoped names so concurrent writers contend on one asset."""
    return f"request-event-{sequence:08d}.json"

def _read_verified_ledger(
    repo: str, task_id: str, runner, *, include_raw: bool = False,
    repair_missing_checkpoint: bool = True,
    intent_run_id: str | None = None,
) -> list[dict]:
    from scripts.storage.task_release_namespace import legacy_intent_run_id
    selected_run_id = legacy_intent_run_id(task_id) if intent_run_id is None else intent_run_id
    tag = f"wordstat-{selected_run_id}"
    assets = _asset_names(repo, tag, runner)
    if assets is None:
        return []
    with tempfile.TemporaryDirectory(prefix="wordstat-ledger-verify-") as directory:
        root = Path(directory)
        _verify_intent_for_ledger_run_id(
            repo, task_id, selected_run_id, root, runner,
        )
        assets_root = root / "assets"
        assets_root.mkdir()
        _run(["gh", "release", "download", tag, "--repo", repo, "--dir", str(assets_root)], runner)
        names = {path.name for path in assets_root.iterdir() if path.is_file()}
        if len(names) > 1000:
            raise RuntimeError(f"task request ledger Release exceeds the 1,000 asset limit for task {task_id}")
        intent_name = f"wordstat-task-{task_id}.intent.json"
        intent_manifest_name = f"{intent_name}.manifest.json"
        event_names = {name for name in names if name.startswith("request-") and name.endswith(".json")}
        checkpoint_names = {name for name in names if name.startswith("ledger-checkpoint-") and name.endswith(".json")}
        if event_names and not checkpoint_names and any(
            re.fullmatch(r"request-[A-Za-z0-9-]{1,80}\.json", name)
            and not re.fullmatch(r"request-event-\d{8}\.json", name)
            for name in event_names
        ):
            raise RuntimeError(f"Uncheckpointed legacy API request events for task {task_id}")
        if names != ({intent_name, intent_manifest_name} | event_names | checkpoint_names):
            raise RuntimeError(f"unexpected asset in task request ledger Release for task {task_id}")
        events = {}
        checkpoints = {}
        for name in event_names:
            try:
                payload = json.loads((assets_root / name).read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise RuntimeError(f"Invalid durable API request event: {name}") from exc
            legacy_match = re.fullmatch(r"request-([A-Za-z0-9-]{1,80})\.json", name)
            sequence_match = re.fullmatch(r"request-event-(\d{8})\.json", name)
            if (not (legacy_match or sequence_match) or not isinstance(payload, dict)
                    or set(payload) != {"schema_version", "task_id", "sequence", "request_id", "service", "requested_at", "previous_event_hash", "event_hash"}
                    or type(payload.get("schema_version")) is not int or payload["schema_version"] != _LEDGER_EVENT_SCHEMA
                    or payload.get("task_id") != task_id
                    or not isinstance(payload.get("request_id"), str)
                    or not re.fullmatch(r"[A-Za-z0-9-]{1,80}", payload["request_id"])
                    or (legacy_match and not sequence_match and payload.get("request_id") != legacy_match.group(1))
                    or (sequence_match and int(sequence_match.group(1)) != payload.get("sequence"))
                    or type(payload.get("sequence")) is not int or payload["sequence"] < 1
                    or not isinstance(payload.get("service"), str) or not payload["service"].strip()
                    or isinstance(payload.get("requested_at"), bool)
                    or not isinstance(payload.get("requested_at"), (int, float))
                    or not math.isfinite(float(payload["requested_at"]))
                    or not isinstance(payload.get("previous_event_hash"), str)
                    or not re.fullmatch(r"[0-9a-f]{64}", payload["previous_event_hash"])):
                raise RuntimeError(f"Invalid durable API request event: {name}")
            body = {key: value for key, value in payload.items() if key != "event_hash"}
            if payload.get("event_hash") != _canonical_digest(body):
                raise RuntimeError(f"API request event checksum mismatch: {name}")
            if payload["sequence"] in events:
                raise RuntimeError(f"Duplicate API request sequence {payload['sequence']}")
            events[payload["sequence"]] = payload
        for name in checkpoint_names:
            match = re.fullmatch(r"ledger-checkpoint-(\d{8})\.json", name)
            if not match:
                raise RuntimeError(f"Invalid ledger checkpoint filename: {name}")
            try:
                payload = json.loads((assets_root / name).read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise RuntimeError(f"Invalid ledger checkpoint: {name}") from exc
            seq = int(match.group(1))
            if (not isinstance(payload, dict) or set(payload) != {"schema_version", "task_id", "sequence", "event_hash", "checkpoint_hash"}
                    or type(payload.get("schema_version")) is not int or payload["schema_version"] != 1
                    or payload.get("task_id") != task_id or type(payload.get("sequence")) is not int or payload.get("sequence") != seq
                    or not isinstance(payload.get("event_hash"), str)
                    or not re.fullmatch(r"[0-9a-f]{64}", payload["event_hash"])):
                raise RuntimeError(f"Invalid ledger checkpoint: {name}")
            body = {key: value for key, value in payload.items() if key != "checkpoint_hash"}
            if payload.get("checkpoint_hash") != _canonical_digest(body):
                raise RuntimeError(f"Ledger checkpoint checksum mismatch: {name}")
            checkpoints[seq] = payload
        count = len(events)
        expected_sequences = set(range(1, count + 1))
        if set(events) != expected_sequences:
            raise RuntimeError(f"Missing or extra event/checkpoint sequence for task {task_id}")
        checkpoint_sequences = set(checkpoints)
        missing_checkpoints = expected_sequences - checkpoint_sequences
        extra_checkpoints = checkpoint_sequences - expected_sequences
        if extra_checkpoints:
            raise RuntimeError(f"Missing API request event or checkpoint for task {task_id}")
        # A single missing checkpoint is repairable only for the final,
        # sequence-named schema-v2 event. The request callback cannot return
        # to the HTTP caller until this checkpoint and the independent anchor
        # are published, so this exact crash window is pre-HTTP.
        repair_sequence = count if missing_checkpoints == {count} else None
        if missing_checkpoints and (
            repair_sequence is None
            or f"request-event-{repair_sequence:08d}.json" not in event_names
            or events[repair_sequence]["schema_version"] != _LEDGER_EVENT_SCHEMA
            or len(missing_checkpoints) != 1
        ):
            raise RuntimeError(f"Missing API request event or checkpoint for task {task_id}")
        previous_hash = "0" * 64
        result = []
        raw_result = []
        for seq in range(1, count + 1):
            event = events[seq]
            if event["previous_event_hash"] != previous_hash:
                raise RuntimeError(f"API request event hash chain mismatch at sequence {seq}")
            if seq in checkpoints and checkpoints[seq]["event_hash"] != event["event_hash"]:
                raise RuntimeError(f"API request event chain/checkpoint mismatch at sequence {seq}")
            previous_hash = event["event_hash"]
            raw_result.append(dict(event))
            result.append({"request_id": event["request_id"], "service": event["service"], "requested_at": float(event["requested_at"])})
        if repair_sequence is not None and not repair_missing_checkpoint:
            raise RuntimeError(f"Missing final API request checkpoint for task {task_id}; read-only raw ledger inspection cannot repair it")
        if repair_sequence is not None:
            # Before mutating a partially published ledger, prove that the
            # independent anchor chain is a prefix of this exact event chain.
            # An anchor-ahead or divergent chain can indicate that a formerly
            # completed request asset was removed/replaced; repairing its
            # checkpoint first would mutate an already ambiguous history.
            from scripts.storage.task_request_anchor_store import _read_task_anchors
            anchors = _read_task_anchors(repo, task_id, runner)
            # A matching anchor at the repair sequence proves that this
            # event was previously checkpointed and anchored. Its checkpoint
            # disappearing is therefore history drift, not the pre-anchor
            # crash window that this repair is allowed to complete.
            if len(anchors) >= repair_sequence:
                raise RuntimeError(
                    f"Independent request anchor already covers the incomplete ledger tail for {task_id}"
                )
            for anchor in anchors:
                sequence = anchor["sequence"]
                if anchor["event_hash"] != events[sequence]["event_hash"]:
                    raise RuntimeError(
                        f"Independent request anchor diverges from incomplete ledger at sequence {sequence}"
                    )
            checkpoint_body = {
                "schema_version": 1,
                "task_id": task_id,
                "sequence": repair_sequence,
                "event_hash": events[repair_sequence]["event_hash"],
            }
            checkpoint = {
                **checkpoint_body,
                "checkpoint_hash": _canonical_digest(checkpoint_body),
            }
            _upload_ledger_asset(
                repo, tag, _checkpoint_name(repair_sequence), checkpoint, runner
            )
            checkpoints[repair_sequence] = checkpoint
        if len({event["request_id"] for event in result}) != len(result):
            raise RuntimeError(f"Duplicate request ID in task ledger {task_id}")
        return raw_result if include_raw else result

def _read_verified_ledger_raw(
    repo: str, task_id: str, runner, *, intent_run_id: str | None = None,
) -> list[dict]:
    """Read the raw chain from an exact, payload-verified intent namespace.

    Supplying a V2 run ID validates its exact tag and schema-v4 marker. This
    low-level read does not perform complete repository inventory selection,
    anchor reconciliation, or collection authorization.
    """
    return _read_verified_ledger(
        repo, task_id, runner, include_raw=True,
        repair_missing_checkpoint=False, intent_run_id=intent_run_id,
    )


def _read_verified_v2_ledger_raw(repo: str, task_id: str, runner) -> list[dict]:
    """Read-only V2 ledger reader; caller must first pass complete inventory gate."""
    from scripts.storage.task_release_namespace import v2_intent_run_id
    return _read_verified_ledger_raw(
        repo, task_id, runner, intent_run_id=v2_intent_run_id(task_id),
    )

def _inspect_v2_ledger_anchor_binding(repo: str, task_id: str, runner) -> dict:
    """Read and compare the complete V2 ledger and independent anchor chains.

    Read-only: ledger-ahead is reported as a required append, never repaired.
    Caller must first establish a complete repository inventory and validate
    the requested task's final namespace selection. This helper does neither.
    """
    from scripts.storage.task_request_anchor_store import _read_task_anchors
    from scripts.storage.task_request_namespace_binding import reconcile_v2_ledger_and_anchors
    events = _read_verified_v2_ledger_raw(repo, task_id, runner)
    anchors = _read_task_anchors(repo, task_id, runner)
    return reconcile_v2_ledger_and_anchors(
        task_id, events, anchors, namespace_version=2,
    )



def inspect_v2_task_recovery(repo: str, task_id: str, runner=None) -> dict:
    """Read-only fail-closed inspection of a V2 task's complete recovery evidence.

    This is deliberately not a collection authorization API. Missing records,
    legacy collisions, partial paid attempts, payload mismatches, ledger/anchor
    drift, or inventory changes all return/raise a blocked outcome. In
    particular, absence from inventory never authorizes recollection.
    """
    from scripts.storage.task_release_inventory import fetch_task_release_inventory
    from scripts.storage.task_release_namespace import (
        resolve_task_namespace_from_inventory, v2_intent_run_id,
        v2_result_run_id, validate_v2_tag,
    )
    from scripts.storage.task_release_schema_v4 import validate_v2_result_binding_payload

    command_runner = runner or subprocess.run
    inventory = fetch_task_release_inventory(repo, runner=command_runner)
    resolution = resolve_task_namespace_from_inventory(task_id, inventory)
    if resolution.get("status") != "v2_payload_validation_required":
        return {
            "status": "blocked",
            "task_id": task_id,
            "namespace_resolution": resolution,
            "recollection_authorized": False,
        }

    intent_run_id = v2_intent_run_id(task_id)
    result_run_id = v2_result_run_id(task_id)
    expected_intent_tag = f"wordstat-{intent_run_id}"
    expected_result_tag = f"wordstat-{result_run_id}"
    validate_v2_tag(expected_intent_tag, role="intent", task_id=task_id)
    validate_v2_tag(expected_result_tag, role="result", task_id=task_id)
    if resolution.get("intent_tags") != [expected_intent_tag]:
        return {
            "status": "blocked_incomplete_paid_attempt",
            "task_id": task_id,
            "reason": "exactly one V2 intent Release is required",
            "recollection_authorized": False,
        }
    if resolution.get("result_tags") != [expected_result_tag]:
        return {
            "status": "blocked_incomplete_paid_attempt",
            "task_id": task_id,
            "reason": "V2 intent exists but its result Release is absent or incomplete",
            "recollection_authorized": False,
        }

    csv_name = f"wordstat-task-{task_id}.csv"
    binding_name = _result_binding_name(task_id)
    expected_assets = {csv_name, f"{csv_name}.manifest.json", binding_name}
    actual_assets = _asset_names(repo, expected_result_tag, command_runner)
    if actual_assets != expected_assets:
        return {
            "status": "blocked_result_inventory",
            "task_id": task_id,
            "expected_assets": sorted(expected_assets),
            "actual_assets": sorted(actual_assets or set()),
            "recollection_authorized": False,
        }

    with tempfile.TemporaryDirectory(prefix="wordstat-v2-recovery-inspect-") as directory:
        root = Path(directory)
        marker_path = _verify_intent_for_ledger_run_id(
            repo, task_id, intent_run_id, root / "intent", command_runner,
            expected_asset_identities=_inventory_asset_identities(
                inventory, expected_intent_tag,
                {f"wordstat-task-{task_id}.intent.json", f"wordstat-task-{task_id}.intent.json.manifest.json"},
            ),
        )
        marker = json.loads(marker_path.read_text(encoding="utf-8"))
        provenance = marker["provenance"]
        result_partition_assets = _inventory_asset_identities(
            inventory, expected_result_tag,
            {csv_name, f"{csv_name}.manifest.json"},
        )
        csv_path = download_partition(
            repo, result_run_id, root / "result", runner=command_runner,
            allow_additional_assets=True,
            expected_asset_identities=result_partition_assets,
        )
        if csv_path.name != csv_name or not csv_path.is_file() or csv_path.is_symlink():
            raise RuntimeError("V2 task result CSV path is invalid")
        binding_dir = root / "binding"
        binding_dir.mkdir()
        binding_identity = _inventory_asset_identities(
            inventory, expected_result_tag, {binding_name},
        )[0]
        binding_path = download_release_asset_by_id(
            repo, binding_identity["asset_id"], binding_dir / binding_name,
            command_runner, expected_name=binding_name,
            expected_size=binding_identity["size"],
            expected_digest=binding_identity.get("digest"),
        )
        if not binding_path.is_file() or binding_path.is_symlink():
            raise RuntimeError("V2 task result binding is missing or unsafe")
        try:
            binding = json.loads(binding_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError("V2 task result binding is malformed") from exc
        csv_bytes = csv_path.read_bytes()
        validate_v2_result_binding_payload(binding, task_id, csv_bytes, provenance)
        ledger_anchor = _inspect_v2_ledger_anchor_binding(repo, task_id, command_runner)
        if ledger_anchor.get("status") != "matched":
            return {
                "status": "blocked_ledger_anchor_mismatch",
                "task_id": task_id,
                "ledger_anchor": ledger_anchor,
                "recollection_authorized": False,
            }
        if _asset_names(repo, expected_result_tag, command_runner) != expected_assets:
            raise RuntimeError("V2 task result assets changed during payload verification")
        if _asset_names(repo, expected_intent_tag, command_runner) is None:
            raise RuntimeError("V2 task intent Release disappeared during payload verification")
        if _inspect_v2_ledger_anchor_binding(repo, task_id, command_runner) != ledger_anchor:
            raise RuntimeError("V2 request ledger or independent anchors changed during recovery inspection")
        result = {
            "status": "verified_result_restorable",
            "task_id": task_id,
            "namespace": "v2",
            "intent_tag": expected_intent_tag,
            "result_tag": expected_result_tag,
            "csv_size_bytes": len(csv_bytes),
            "csv_sha256": hashlib.sha256(csv_bytes).hexdigest(),
            "provenance": provenance,
            "binding_sha256": binding["binding_sha256"],
            "ledger_anchor": ledger_anchor,
            "recollection_authorized": False,
        }

    final_inventory = fetch_task_release_inventory(repo, runner=command_runner)
    if final_inventory != inventory:
        raise RuntimeError(
            "task Release inventory changed during V2 recovery inspection; "
            "no recovery or recollection decision is safe"
        )
    return result



def _restore_v2_task_result_with_status(
    repo: str, task_id: str, destination_dir: str | Path, runner=None,
) -> tuple[Path, bool]:
    """Restore a fully verified V2 task CSV without overwriting different bytes.

    The complete read-only recovery gate runs first. The payload is then
    downloaded and independently revalidated before atomic no-clobber
    publication into the destination directory. This function never calls
    Wordstat and never authorizes a new paid attempt.
    """
    from scripts.storage.task_release_inventory import fetch_task_release_inventory
    from scripts.storage.task_release_namespace import (
        v2_intent_run_id, v2_result_run_id,
    )
    from scripts.storage.task_release_schema_v4 import validate_v2_result_binding_payload

    _validate_task_id(task_id)
    command_runner = runner or subprocess.run
    inspected = inspect_v2_task_recovery(repo, task_id, runner=command_runner)
    if inspected.get("status") != "verified_result_restorable":
        raise RuntimeError(
            f"V2 task result is not verified and restorable: {inspected.get('status')}"
        )

    intent_run_id = v2_intent_run_id(task_id)
    result_run_id = v2_result_run_id(task_id)
    intent_tag = f"wordstat-{intent_run_id}"
    result_tag = f"wordstat-{result_run_id}"
    destination = Path(destination_dir)
    if destination.is_symlink():
        raise RuntimeError("Refusing symlinked V2 task restore destination")
    destination.mkdir(parents=True, exist_ok=True)
    if not destination.is_dir() or destination.is_symlink():
        raise RuntimeError("V2 task restore destination is not a safe directory")

    csv_name = f"wordstat-task-{task_id}.csv"
    binding_name = _result_binding_name(task_id)
    expected_assets = {csv_name, f"{csv_name}.manifest.json", binding_name}
    inventory_before = fetch_task_release_inventory(repo, runner=command_runner)

    with tempfile.TemporaryDirectory(prefix="wordstat-v2-task-restore-") as directory:
        root = Path(directory)
        marker_path = _verify_intent_for_ledger_run_id(
            repo, task_id, intent_run_id, root / "intent", command_runner,
            expected_asset_identities=_inventory_asset_identities(
                inventory_before, intent_tag,
                {f"wordstat-task-{task_id}.intent.json", f"wordstat-task-{task_id}.intent.json.manifest.json"},
            ),
        )
        marker = json.loads(marker_path.read_text(encoding="utf-8"))
        provenance = marker["provenance"]
        result_partition_assets = _inventory_asset_identities(
            inventory_before, result_tag,
            {csv_name, f"{csv_name}.manifest.json"},
        )
        restored = download_partition(
            repo, result_run_id, root / "result", runner=command_runner,
            allow_additional_assets=True,
            expected_asset_identities=result_partition_assets,
        )
        if restored.name != csv_name or restored.is_symlink():
            raise RuntimeError("V2 task result restored an unexpected CSV path")

        binding_dir = root / "binding"
        binding_dir.mkdir()
        binding_identity = _inventory_asset_identities(
            inventory_before, result_tag, {binding_name},
        )[0]
        binding_path = download_release_asset_by_id(
            repo, binding_identity["asset_id"], binding_dir / binding_name,
            command_runner, expected_name=binding_name,
            expected_size=binding_identity["size"],
            expected_digest=binding_identity.get("digest"),
        )
        if not binding_path.is_file() or binding_path.is_symlink():
            raise RuntimeError("V2 task result binding is missing or unsafe")
        try:
            binding = json.loads(binding_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError("V2 task result binding is malformed") from exc
        csv_bytes = restored.read_bytes()
        validate_v2_result_binding_payload(binding, task_id, csv_bytes, provenance)
        digest = hashlib.sha256(csv_bytes).hexdigest()
        if (
            len(csv_bytes) != inspected.get("csv_size_bytes")
            or digest != inspected.get("csv_sha256")
            or binding.get("binding_sha256") != inspected.get("binding_sha256")
        ):
            raise RuntimeError("V2 task result changed after the initial recovery inspection")

        ledger_anchor = _inspect_v2_ledger_anchor_binding(repo, task_id, command_runner)
        if ledger_anchor.get("status") != "matched" or ledger_anchor != inspected.get("ledger_anchor"):
            raise RuntimeError("V2 request ledger or anchors changed during task restoration")
        if _asset_names(repo, result_tag, command_runner) != expected_assets:
            raise RuntimeError("V2 task result Release inventory changed during restoration")
        if _asset_names(repo, intent_tag, command_runner) is None:
            raise RuntimeError("V2 task intent Release disappeared during restoration")
        inventory_after = fetch_task_release_inventory(repo, runner=command_runner)
        if inventory_after != inventory_before:
            raise RuntimeError("Task Release inventory changed during V2 restoration")
        target = destination / csv_name
        if target.is_symlink():
            raise RuntimeError("Refusing to overwrite symlinked V2 task result")

        # Pin the directory inode for the complete publication critical section.
        # All temporary-file and target operations below are relative to this
        # descriptor, so replacing the pathname cannot redirect the write.
        directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
        directory_fd = os.open(destination, directory_flags)
        temporary_name = None
        try:
            directory_stat = os.fstat(directory_fd)
            path_stat = os.stat(destination, follow_symlinks=False)
            if (
                not os.path.isdir(destination)
                or (directory_stat.st_dev, directory_stat.st_ino)
                != (path_stat.st_dev, path_stat.st_ino)
            ):
                raise RuntimeError("V2 restore destination changed while being opened")

            def read_target_at_pinned_directory():
                try:
                    target_fd = os.open(
                        csv_name, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0),
                        dir_fd=directory_fd,
                    )
                except FileNotFoundError:
                    return None
                except OSError as exc:
                    raise RuntimeError("V2 task target is unsafe or cannot be opened") from exc
                try:
                    target_stat = os.fstat(target_fd)
                    if not stat.S_ISREG(target_stat.st_mode):
                        raise RuntimeError("V2 task target is not a regular file")
                    chunks = []
                    while True:
                        chunk = os.read(target_fd, 1024 * 1024)
                        if not chunk:
                            break
                        chunks.append(chunk)
                    return b"".join(chunks)
                finally:
                    os.close(target_fd)

            existing_bytes = read_target_at_pinned_directory()
            if existing_bytes is not None:
                if len(existing_bytes) != len(csv_bytes) or hashlib.sha256(existing_bytes).hexdigest() != digest:
                    raise RuntimeError("Refusing to overwrite a different existing V2 task result")
                return target, False

            temporary_name = f".{csv_name}.{secrets.token_hex(12)}.restore"
            temporary_fd = os.open(
                temporary_name,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
                0o600,
                dir_fd=directory_fd,
            )
            with os.fdopen(temporary_fd, "wb") as stream:
                stream.write(csv_bytes)
                stream.flush()
                os.fsync(stream.fileno())

            staged_fd = os.open(
                temporary_name, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0),
                dir_fd=directory_fd,
            )
            try:
                staged_stat = os.fstat(staged_fd)
                if (
                    not stat.S_ISREG(staged_stat.st_mode)
                    or staged_stat.st_size != len(csv_bytes)
                ):
                    raise RuntimeError("Staged V2 task result has invalid file metadata")
                staged_chunks = []
                while True:
                    chunk = os.read(staged_fd, 1024 * 1024)
                    if not chunk:
                        break
                    staged_chunks.append(chunk)
                if hashlib.sha256(b"".join(staged_chunks)).hexdigest() != digest:
                    raise RuntimeError("Staged V2 task result failed byte verification")
            finally:
                os.close(staged_fd)

            published = False
            try:
                os.link(
                    temporary_name, csv_name,
                    src_dir_fd=directory_fd, dst_dir_fd=directory_fd,
                    follow_symlinks=False,
                )
                published = True
            except FileExistsError:
                concurrent_bytes = read_target_at_pinned_directory()
                if (
                    concurrent_bytes is None
                    or len(concurrent_bytes) != len(csv_bytes)
                    or hashlib.sha256(concurrent_bytes).hexdigest() != digest
                ):
                    raise RuntimeError("Concurrent V2 restore published different target bytes")

            os.fsync(directory_fd)
            final_bytes = read_target_at_pinned_directory()
            if (
                final_bytes is None
                or len(final_bytes) != len(csv_bytes)
                or hashlib.sha256(final_bytes).hexdigest() != digest
            ):
                raise RuntimeError("Atomically restored V2 task result failed final verification")

            # The returned pathname must still name the pinned directory.
            final_path_stat = os.stat(destination, follow_symlinks=False)
            if (directory_stat.st_dev, directory_stat.st_ino) != (
                final_path_stat.st_dev, final_path_stat.st_ino
            ):
                raise RuntimeError("V2 restore destination pathname changed during publication")
            return target, published
        finally:
            if temporary_name is not None:
                try:
                    os.unlink(temporary_name, dir_fd=directory_fd)
                except FileNotFoundError:
                    pass
            os.close(directory_fd)




def restore_v2_task_result(
    repo: str, task_id: str, destination_dir: str | Path, runner=None,
) -> Path:
    """Public single-task restore API; returns the verified CSV path."""
    path, _created = _restore_v2_task_result_with_status(
        repo, task_id, destination_dir, runner=runner,
    )
    return path



def restore_v2_task_results(
    repo: str, task_ids: list[str] | tuple[str, ...],
    destination_dir: str | Path, runner=None,
) -> dict:
    """Preflight and restore a deterministic batch of V2 task CSV results.

    Every task must pass the read-only recovery gate before the first local
    file is published. A blocked preflight therefore produces no batch writes.
    Publication is intentionally per-file, not a multi-file filesystem
    transaction: if a later restore fails, earlier verified files remain and
    the report identifies exactly which tasks completed.
    """
    from scripts.storage.task_release_inventory import fetch_task_release_inventory

    if not isinstance(task_ids, (list, tuple)) or not task_ids:
        raise ValueError("task_ids must be a non-empty list or tuple")
    normalized = []
    seen = set()
    for task_id in task_ids:
        _validate_task_id(task_id)
        if task_id in seen:
            raise ValueError(f"duplicate task_id in V2 restore batch: {task_id}")
        seen.add(task_id)
        normalized.append(task_id)
    normalized.sort()

    destination = Path(destination_dir)
    if destination.is_symlink():
        raise RuntimeError("Refusing symlinked V2 batch restore destination")
    if destination.exists() and not destination.is_dir():
        raise RuntimeError("V2 batch restore destination is not a directory")

    command_runner = runner or subprocess.run
    report = {
        "status": "preflight_blocked",
        "repository": repo,
        "task_ids": normalized,
        "destination_dir": str(destination),
        "items": [],
        "completed": 0,
        "remaining": len(normalized),
        "recollection_authorized": False,
        "final_inventory_verified": None,
    }
    preflight = []
    try:
        # Capture one complete inventory around the whole read-only preflight.
        inventory_before = fetch_task_release_inventory(repo, runner=command_runner)
        for task_id in normalized:
            inspected = inspect_v2_task_recovery(repo, task_id, runner=command_runner)
            if inspected.get("status") != "verified_result_restorable":
                report["items"].append({
                    "task_id": task_id,
                    "status": "blocked",
                    "reason": inspected.get("status", "unverified"),
                    "inspection": inspected,
                })
                continue
            target = destination / f"wordstat-task-{task_id}.csv"
            if target.is_symlink():
                report["items"].append({
                    "task_id": task_id,
                    "status": "blocked",
                    "reason": "target_is_symlink",
                })
                continue
            existed = target.exists()
            if existed and (
                not target.is_file()
                or target.stat().st_size != inspected["csv_size_bytes"]
                or hashlib.sha256(target.read_bytes()).hexdigest() != inspected["csv_sha256"]
            ):
                report["items"].append({
                    "task_id": task_id,
                    "status": "blocked",
                    "reason": "different_local_target_exists",
                })
                continue
            entry = {
                "task_id": task_id,
                "target_existed": existed,
                "csv_size_bytes": inspected["csv_size_bytes"],
                "csv_sha256": inspected["csv_sha256"],
            }
            preflight.append(entry)
            report["items"].append({
                "task_id": task_id,
                "status": "preflight_verified",
                "target_existed": existed,
                "size_bytes": inspected["csv_size_bytes"],
                "sha256": inspected["csv_sha256"],
            })
        inventory_after = fetch_task_release_inventory(repo, runner=command_runner)
        if inventory_after != inventory_before:
            raise RuntimeError("Task Release inventory changed during V2 batch preflight")
    except Exception as exc:
        for item in report["items"]:
            if item["status"] == "preflight_verified":
                item["status"] = "blocked_preflight_error"
                item["reason"] = "batch_preflight_aborted; no files were published"
        inspected_ids = {item["task_id"] for item in report["items"]}
        for task_id in normalized:
            if task_id not in inspected_ids:
                report["items"].append({
                    "task_id": task_id,
                    "status": "not_checked",
                    "reason": "preflight_aborted_before_inspection",
                })
        report["status"] = "preflight_error"
        report["error"] = str(exc)
        report["remaining"] = len(normalized)
        return report

    if len(preflight) != len(normalized):
        for item in report["items"]:
            if item["status"] == "preflight_verified":
                item["status"] = "blocked_batch_preflight"
                item["reason"] = "another_task_failed_preflight; no files were published"
        report["status"] = "preflight_blocked"
        report["remaining"] = len(normalized)
        return report

    try:
        destination.mkdir(parents=True, exist_ok=True)
        if destination.is_symlink() or not destination.is_dir():
            raise RuntimeError("V2 batch restore destination changed before publication")
    except Exception as exc:
        for item in report["items"]:
            if item["status"] == "preflight_verified":
                item["status"] = "blocked_preflight_error"
                item["reason"] = "destination_setup_failed; no files were published"
        report["status"] = "preflight_error"
        report["error"] = str(exc)
        report["remaining"] = len(normalized)
        return report

    report["status"] = "restoring"
    for index, item in enumerate(preflight):
        task_id = item["task_id"]
        try:
            restored, created = _restore_v2_task_result_with_status(
                repo, task_id, destination, runner=command_runner,
            )
            if (
                restored.name != f"wordstat-task-{task_id}.csv"
                or restored.is_symlink()
                or not restored.is_file()
                or restored.stat().st_size != item["csv_size_bytes"]
                or hashlib.sha256(restored.read_bytes()).hexdigest() != item["csv_sha256"]
            ):
                raise RuntimeError("Batch restore returned a path with unexpected bytes")
            status = "restored" if created else "already_present"
            report["items"][index] = {
                "task_id": task_id,
                "status": status,
                "path": str(restored),
                "size_bytes": item["csv_size_bytes"],
                "sha256": item["csv_sha256"],
            }
            report["completed"] += 1
            report["remaining"] = len(normalized) - report["completed"]
        except Exception as exc:
            report["items"][index] = {
                "task_id": task_id,
                "status": "blocked",
                "reason": "restore_failed",
                "error": str(exc),
            }
            not_attempted = [x["task_id"] for x in preflight[index + 1:]]
            for offset, pending in enumerate(preflight[index + 1:], start=index + 1):
                report["items"][offset] = {
                    "task_id": pending["task_id"],
                    "status": "not_attempted",
                    "reason": "earlier_task_restore_failed",
                }
            report["status"] = "partial" if report["completed"] else "restore_blocked"
            report["remaining"] = len(normalized) - report["completed"]
            report["not_attempted"] = not_attempted
            return report

    try:
        final_inventory = fetch_task_release_inventory(repo, runner=command_runner)
        if final_inventory != inventory_before:
            report["final_inventory_verified"] = False
            report["status"] = "completed_with_inventory_drift"
            report["error"] = "Task Release inventory changed during V2 batch restore"
            return report
        report["final_inventory_verified"] = True
    except Exception as exc:
        report["final_inventory_verified"] = False
        report["status"] = "completed_with_inventory_check_error"
        report["error"] = str(exc)
        return report

    report["status"] = "completed"
    report["remaining"] = 0
    return report


def _upload_ledger_asset(repo: str, tag: str, name: str, payload: dict, runner) -> None:
    with tempfile.TemporaryDirectory(prefix="wordstat-ledger-upload-") as directory:
        root = Path(directory)
        path = root / name
        path.write_text(json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n", encoding="utf-8")
        _run(["gh", "release", "upload", tag, str(path), "--repo", repo], runner)
        verify = root / "verify"
        _run(["gh", "release", "download", tag, "--repo", repo, "--pattern", name, "--dir", str(verify)], runner)
        uploaded = verify / name
        if not uploaded.is_file() or uploaded.read_bytes() != path.read_bytes():
            raise RuntimeError(f"Durable ledger asset failed read-back verification: {name}")

def _verified_ledger_head(
    repo: str, task_id: str, runner, *, intent_run_id: str | None = None,
) -> tuple[int, str]:
    """Return sequence/hash after validation in the explicitly selected namespace."""
    events = _read_verified_ledger(
        repo, task_id, runner, intent_run_id=intent_run_id,
    )
    if not events:
        return 0, "0" * 64
    return len(events), _read_verified_ledger_hash(
        repo, task_id, runner, intent_run_id=intent_run_id,
    )

def _reconcile_task_request_anchor(
    repo: str, task_id: str, runner, *, intent_run_id: str | None = None,
) -> dict | None:
    """Reconcile a verified ledger-ahead crash in one explicit intent namespace."""
    sequence, event_hash = _verified_ledger_head(
        repo, task_id, runner, intent_run_id=intent_run_id,
    )
    try:
        verify_task_request_anchor(repo, task_id, sequence, event_hash, runner=runner)
    except RuntimeError as exc:
        message = str(exc)
        if sequence > 0 and "sequence mismatch" in message:
            # Anchor store is append-only. It may be behind only when the
            # verified ledger is ahead; an anchor ahead of the ledger is fatal.
            anchors_sequence = _anchor_sequence(repo, task_id, runner)
            if anchors_sequence < sequence:
                for seq in range(anchors_sequence + 1, sequence + 1):
                    digest = event_hash if seq == sequence else _event_hash_at(
                        repo, task_id, seq, runner, intent_run_id=intent_run_id,
                    )
                    record_task_request_anchor(repo, task_id, seq, digest, runner=runner)
                return verify_task_request_anchor(repo, task_id, sequence, event_hash, runner=runner)
        raise
    return verify_task_request_anchor(repo, task_id, sequence, event_hash, runner=runner)

def _anchor_sequence(repo: str, task_id: str, runner) -> int:
    from scripts.storage.task_request_anchor_store import _read_task_anchors
    return len(_read_task_anchors(repo, task_id, runner))

def _event_hash_at(
    repo: str, task_id: str, sequence: int, runner, *,
    intent_run_id: str | None = None,
) -> str:
    from scripts.storage.task_release_namespace import legacy_intent_run_id
    selected_run_id = legacy_intent_run_id(task_id) if intent_run_id is None else intent_run_id
    tag = f"wordstat-{selected_run_id}"
    with tempfile.TemporaryDirectory(prefix="wordstat-ledger-anchor-repair-") as directory:
        root = Path(directory)
        _verify_intent_for_ledger_run_id(repo, task_id, selected_run_id, root / "intent", runner)
        assets_root = root / "assets"
        assets_root.mkdir()
        _run(["gh", "release", "download", tag, "--repo", repo, "--dir", str(assets_root)], runner)
        root = assets_root
        matches = list(root.glob(f"{_checkpoint_name(sequence)}"))
        if len(matches) != 1:
            raise RuntimeError(f"Missing verified checkpoint for task {task_id} sequence {sequence}")
        payload = json.loads(matches[0].read_text(encoding="utf-8"))
        body = {key: value for key, value in payload.items() if key != "checkpoint_hash"}
        if (payload.get("task_id") != task_id or payload.get("sequence") != sequence
                or payload.get("checkpoint_hash") != _canonical_digest(body)):
            raise RuntimeError(f"Invalid checkpoint while reconciling anchor for {task_id}")
        return events_hash_from_checkpoint(payload)

def record_v2_task_request_event(
    repo: str, task_id: str, request_id: str, requested_at: float,
    service: str = "yandex_wordstat", runner=None, *,
    owner_token: str | None = None,
) -> dict:
    """Reserve one V2 API request and verify its independent anchor before HTTP.

    The caller must invoke the provider only after this function returns.
    Reusing an existing reservation is always blocked because the prior
    process may have reached the provider before crashing.
    """
    _validate_task_id(task_id)
    if not isinstance(request_id, str) or not re.fullmatch(r"[A-Za-z0-9-]{1,80}", request_id):
        raise ValueError("request_id contains unsupported characters")
    if not isinstance(service, str) or not service.strip():
        raise ValueError("service must be a non-empty string")
    if isinstance(requested_at, bool) or not isinstance(requested_at, (int, float)) or not math.isfinite(float(requested_at)):
        raise ValueError("requested_at must be a finite number")
    from scripts.storage.task_release_inventory import fetch_task_release_inventory
    from scripts.storage.task_release_namespace import (
        resolve_task_namespace_from_inventory, v2_intent_run_id,
    )

    command_runner = runner or subprocess.run
    run_id = v2_intent_run_id(task_id)
    tag = f"wordstat-{run_id}"
    inventory = fetch_task_release_inventory(repo, runner=command_runner)
    resolution = resolve_task_namespace_from_inventory(task_id, inventory)
    if resolution.get("status") == "absent_from_complete_inventory":
        raise RuntimeError("cannot record a V2 API request before the task intent marker")
    if (
        resolution.get("status") != "v2_payload_validation_required"
        or resolution.get("intent_tags") != [tag]
    ):
        raise RuntimeError(
            f"V2 task namespace is not uniquely verified for request reservation: "
            f"{resolution.get('status')}"
        )
    with tempfile.TemporaryDirectory(prefix="wordstat-v2-owner-check-") as directory:
        marker = _verify_intent_for_ledger_run_id(
            repo, task_id, run_id, Path(directory) / "intent", command_runner,
            expected_asset_identities=_inventory_asset_identities(
                inventory, tag,
                {
                    f"wordstat-task-{task_id}.intent.json",
                    f"wordstat-task-{task_id}.intent.json.manifest.json",
                },
            ),
        )
        intent_payload = json.loads(marker.read_text(encoding="utf-8"))
    owner_token = _require_task_owner_token(
        repo, task_id, owner_token, "request reservation",
    )
    if intent_payload.get("owner_token") != owner_token:
        raise RuntimeError(f"V2 task intent owner token mismatch for {task_id}; refusing request reservation")

    current_assets = _asset_names(repo, tag, command_runner)
    if current_assets is None:
        raise RuntimeError("cannot record a V2 API request before its intent marker")
    events = _read_verified_ledger(
        repo, task_id, command_runner, intent_run_id=run_id,
    )
    _reconcile_task_request_anchor(
        repo, task_id, command_runner, intent_run_id=run_id,
    )
    normalized = {
        "request_id": request_id,
        "service": service,
        "requested_at": float(requested_at),
    }
    existing = next((event for event in events if event["request_id"] == request_id), None)
    if existing is not None:
        if existing != normalized:
            raise RuntimeError(f"Conflicting durable API request event: {request_id}")
        raise RuntimeError(
            f"V2 API request reservation already exists for task {task_id}: {request_id}; "
            "refusing to authorize a duplicate or ambiguous HTTP attempt"
        )
    _ensure_request_ledger_capacity(len(current_assets))
    sequence = len(events) + 1
    previous_hash = "0" * 64
    if events:
        previous_hash = _read_verified_ledger_hash(
            repo, task_id, command_runner, intent_run_id=run_id,
        )
    body = {
        "schema_version": _LEDGER_EVENT_SCHEMA,
        "task_id": task_id,
        "sequence": sequence,
        "request_id": request_id,
        "service": service,
        "requested_at": float(requested_at),
        "previous_event_hash": previous_hash,
    }
    event = {**body, "event_hash": _canonical_digest(body)}
    _upload_ledger_asset(repo, tag, _request_event_name(sequence), event, command_runner)
    checkpoint_body = {
        "schema_version": 1,
        "task_id": task_id,
        "sequence": sequence,
        "event_hash": event["event_hash"],
    }
    checkpoint = {
        **checkpoint_body,
        "checkpoint_hash": _canonical_digest(checkpoint_body),
    }
    _upload_ledger_asset(
        repo, tag, _checkpoint_name(sequence), checkpoint, command_runner,
    )
    record_task_request_anchor(
        repo, task_id, sequence, event["event_hash"], runner=command_runner,
    )
    verified_events = _read_verified_ledger_raw(
        repo, task_id, command_runner, intent_run_id=run_id,
    )
    binding = _inspect_v2_ledger_anchor_binding(repo, task_id, command_runner)
    if (
        len(verified_events) != sequence
        or verified_events[-1].get("event_hash") != event["event_hash"]
        or binding.get("status") != "matched"
    ):
        raise RuntimeError(
            f"V2 request reservation or independent anchor failed final verification for {task_id}"
        )
    return {
        **normalized,
        "sequence": sequence,
        "event_hash": event["event_hash"],
        "namespace": "v2",
    }


def record_task_request_event(repo: str, task_id: str, request_id: str, requested_at: float,
                              service: str = "yandex_wordstat", runner=None, *,
                              owner_token: str | None = None) -> dict:
    """Append a hash-chained request event and its immutable checkpoint."""
    _validate_task_id(task_id)
    if not isinstance(request_id, str) or not re.fullmatch(r"[A-Za-z0-9-]{1,80}", request_id):
        raise ValueError("request_id contains unsupported characters")
    if not isinstance(service, str) or not service.strip():
        raise ValueError("service must be a non-empty string")
    if isinstance(requested_at, bool) or not isinstance(requested_at, (int, float)) or not math.isfinite(float(requested_at)):
        raise ValueError("requested_at must be a finite number")
    owner_token = _require_task_owner_token(repo, task_id, owner_token, "request reservation")
    tag = f"wordstat-{_intent_run_id(task_id)}"
    command_runner = runner or subprocess.run
    # Fence every request-event publication to the exact first publisher that
    # won the durable task-intent marker. A stale or unrelated process cannot
    # append a paid-request reservation merely because the marker exists.
    with tempfile.TemporaryDirectory(prefix="wordstat-task-owner-check-") as directory:
        marker = _verify_intent(repo, task_id, Path(directory) / "intent", runner=runner)
        try:
            intent_payload = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"task intent owner could not be verified for {task_id}") from exc
    if intent_payload.get("owner_token") != owner_token:
        raise RuntimeError(f"task intent owner token mismatch for {task_id}; refusing request reservation")
    current_assets = _asset_names(repo, tag, command_runner)
    if current_assets is None:
        raise RuntimeError("cannot record an API request before the task intent marker")
    events = _read_verified_ledger(repo, task_id, command_runner)
    # Complete any prior ledger-ahead crash before appending another request.
    _reconcile_task_request_anchor(repo, task_id, command_runner)
    normalized = {"request_id": request_id, "service": service, "requested_at": float(requested_at)}
    existing = next((event for event in events if event["request_id"] == request_id), None)
    if existing is not None:
        if existing != normalized:
            raise RuntimeError(f"Conflicting durable API request event: {request_id}")
        # A request event is a one-way pre-HTTP reservation, not an idempotency
        # token that can authorize another HTTP call. The original process may
        # have reached the provider after publishing this event. Reusing the
        # same reservation must therefore fail closed, even when the payload
        # matches byte-for-byte; recovery reads the event through the restore
        # API and never re-enters this write path.
        raise RuntimeError(
            f"API request reservation already exists for task {task_id}: {request_id}; "
            "refusing to authorize a duplicate or ambiguous HTTP attempt"
        )
    # Two immutable assets are required per request. Check both slots before
    # publishing either one so the ledger can never be stranded with an
    # uncheckpointed event at GitHub's per-Release asset ceiling.
    _ensure_request_ledger_capacity(len(current_assets))
    sequence = len(events) + 1
    previous_hash = "0" * 64
    if events:
        previous_hash = _read_verified_ledger_hash(repo, task_id, command_runner)
    body = {"schema_version": _LEDGER_EVENT_SCHEMA, "task_id": task_id, "sequence": sequence,
            "request_id": request_id, "service": service, "requested_at": float(requested_at),
            "previous_event_hash": previous_hash}
    event = {**body, "event_hash": _canonical_digest(body)}
    _upload_ledger_asset(repo, tag, _request_event_name(sequence), event, command_runner)
    checkpoint_body = {"schema_version": 1, "task_id": task_id, "sequence": sequence, "event_hash": event["event_hash"]}
    checkpoint = {**checkpoint_body, "checkpoint_hash": _canonical_digest(checkpoint_body)}
    _upload_ledger_asset(repo, tag, _checkpoint_name(sequence), checkpoint, command_runner)
    # The independent anchor is verified before the caller can make HTTP.
    record_task_request_anchor(repo, task_id, sequence, event["event_hash"], runner=command_runner)
    return {**normalized, "sequence": sequence, "event_hash": event["event_hash"]}

def _read_verified_ledger_hash(
    repo: str, task_id: str, runner, *, intent_run_id: str | None = None,
) -> str:
    from scripts.storage.task_release_namespace import legacy_intent_run_id
    selected_run_id = legacy_intent_run_id(task_id) if intent_run_id is None else intent_run_id
    tag = f"wordstat-{selected_run_id}"
    with tempfile.TemporaryDirectory(prefix="wordstat-ledger-head-") as directory:
        root = Path(directory)
        _verify_intent_for_ledger_run_id(repo, task_id, selected_run_id, root / "intent", runner)
        _run(["gh", "release", "download", tag, "--repo", repo, "--dir", str(root / "assets")], runner)
        root = root / "assets"
        checkpoints = sorted(root.glob("ledger-checkpoint-*.json"))
        if not checkpoints:
            raise RuntimeError("Missing ledger checkpoint for existing events")
        payload = json.loads(checkpoints[-1].read_text(encoding="utf-8"))
        return events_hash_from_checkpoint(payload)

def events_hash_from_checkpoint(payload: dict) -> str:
    value = payload.get("event_hash")
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise RuntimeError("Invalid ledger head checkpoint")
    return value

def restore_task_request_events(repo: str, task_id: str, runner=None) -> list[dict]:
    """Restore request events from the uniquely selected durable task namespace."""
    _validate_task_id(task_id)
    command_runner = runner or subprocess.run
    from scripts.storage.task_release_inventory import fetch_task_release_inventory
    from scripts.storage.task_release_namespace import resolve_task_namespace_from_inventory

    inventory = fetch_task_release_inventory(repo, runner=command_runner)
    resolution = resolve_task_namespace_from_inventory(task_id, inventory)
    status = resolution.get("status")
    if status == "v2_payload_validation_required":
        # Request history is needed even when a paid attempt has not yet
        # produced a CSV. Read it only after its complete event/checkpoint
        # chain matches the independent anchors; never repair or authorize HTTP
        # from this restore path.
        ledger_anchor = _inspect_v2_ledger_anchor_binding(
            repo, task_id, command_runner,
        )
        if ledger_anchor.get("status") != "matched":
            raise RuntimeError(
                f"V2 task request history is not safely restorable: "
                f"{ledger_anchor.get('status')}"
            )
        raw_events = _read_verified_v2_ledger_raw(repo, task_id, command_runner)
        events = [
            {
                "request_id": event["request_id"],
                "service": event["service"],
                "requested_at": float(event["requested_at"]),
            }
            for event in raw_events
        ]
        return sorted(events, key=lambda event: (event["requested_at"], event["request_id"]))
    if status not in {"legacy_payload_validation_required", "absent_from_complete_inventory"}:
        raise RuntimeError(
            f"task namespace is ambiguous or blocked; refusing request-history restore: {status}"
        )
    events = _read_verified_ledger(repo, task_id, command_runner)
    _reconcile_task_request_anchor(repo, task_id, command_runner)
    return sorted(events, key=lambda event: (event["requested_at"], event["request_id"]))

def restore_task_result(
    repo: str, task_id: str, destination_dir: str | Path, runner=None
) -> Path | None:
    """Restore a task result only after complete namespace selection and validation."""
    _validate_task_id(task_id)
    command_runner = runner or subprocess.run
    from scripts.storage.task_release_inventory import fetch_task_release_inventory
    from scripts.storage.task_release_namespace import resolve_task_namespace_from_inventory

    inventory = fetch_task_release_inventory(repo, runner=command_runner)
    resolution = resolve_task_namespace_from_inventory(task_id, inventory)
    namespace_status = resolution.get("status")
    if namespace_status == "v2_payload_validation_required":
        if resolution.get("result_tags") == []:
            raise TaskAttemptInProgressError(
                f"task {task_id} has a V2 paid-attempt intent but no durable result; "
                "automatic recollection is blocked"
            )
        return restore_v2_task_result(
            repo, task_id, destination_dir, runner=command_runner
        )
    if namespace_status not in {
        "legacy_payload_validation_required",
        "absent_from_complete_inventory",
    }:
        raise RuntimeError(
            f"task namespace is ambiguous or blocked; refusing legacy restore/collection fallback: "
            f"{namespace_status}"
        )
    result_run_id = _result_run_id(task_id)
    tag = f"wordstat-{result_run_id}"
    assets = _asset_names(repo, tag, command_runner)
    intent_assets = _asset_names(repo, f"wordstat-{_intent_run_id(task_id)}", command_runner)
    if assets is not None:
        if intent_assets is None:
            raise RuntimeError(f"task {task_id} result exists without its durable paid-attempt marker")
        with tempfile.TemporaryDirectory(prefix="wordstat-task-intent-check-") as directory:
            _verify_intent(repo, task_id, directory, runner=runner)
        provenance = restore_task_provenance(repo, task_id, runner=runner)
        require_binding = provenance is not None
        csv_name = f"wordstat-task-{task_id}.csv"
        manifest_name = f"{csv_name}.manifest.json"
        binding_name = _result_binding_name(task_id)
        expected = {csv_name, manifest_name} | ({binding_name} if require_binding else set())

        # Preserve the legacy recovery path for a runner that died after the
        # CSV upload but before its generic manifest. Schema-v3 additionally
        # requires the separate provenance binding and is never exposed early.
        if not require_binding and assets == {csv_name}:
            with tempfile.TemporaryDirectory(prefix="wordstat-task-partial-repair-") as directory:
                root = Path(directory)
                _run(["gh", "release", "download", tag, "--repo", repo,
                      "--pattern", csv_name, "--dir", str(root)], command_runner)
                partial = root / csv_name
                if not partial.is_file() or partial.is_symlink() or partial.stat().st_size == 0:
                    raise RuntimeError(f"task {task_id} partial CSV could not be safely restored")
                upload_partition(repo, result_run_id, partial, runner=command_runner)
            assets = _asset_names(repo, tag, command_runner)
        if assets != expected:
            raise RuntimeError(f"unexpected or incomplete asset inventory in task result Release for {task_id}")
        _verify_task_result_inventory(
            repo, task_id, command_runner, require_binding=require_binding
        )
        restore_task_request_events(repo, task_id, runner=runner)
        if runner is None:
            restored = download_partition(
                repo, result_run_id, destination_dir,
                allow_additional_assets=require_binding,
            )
        else:
            restored = download_partition(
                repo, result_run_id, destination_dir, runner=runner,
                allow_additional_assets=require_binding,
            )
        _verify_task_result_inventory(
            repo, task_id, command_runner, require_binding=require_binding
        )
        if provenance is not None:
            _verify_result_binding(repo, task_id, restored, provenance, command_runner)
        return restored

    if intent_assets is not None:
        with tempfile.TemporaryDirectory(prefix="wordstat-task-intent-check-") as directory:
            _verify_intent(repo, task_id, directory, runner=runner)
        restore_task_request_events(repo, task_id, runner=runner)
        raise TaskAttemptInProgressError(
            f"task {task_id} has a paid-attempt intent but no durable result; "
            "manual reconciliation or a new task ID is required"
        )
    return None






def inspect_legacy_task_recovery(repo: str, task_id: str, runner=None) -> dict:
    """Read-only fail-closed inspection of a legacy task's complete recovery evidence.

    Unlike restore_task_result(), this API never repairs a partial CSV Release,
    appends ledger checkpoints, or reconciles anchors. Schema-v3 provenance and
    a complete CSV/manifest/binding tuple are mandatory for batch orphan
    adoption. Legacy schema-v1/v2 intents remain inspectable only as blocked
    recovery evidence, never as partition provenance.
    """
    from scripts.storage.task_release_inventory import fetch_task_release_inventory
    from scripts.storage.task_release_namespace import resolve_task_namespace_from_inventory
    from scripts.storage.task_request_anchor_store import _read_task_anchors

    _validate_task_id(task_id)
    command_runner = runner or subprocess.run
    inventory = fetch_task_release_inventory(repo, runner=command_runner)
    resolution = resolve_task_namespace_from_inventory(task_id, inventory)
    if resolution.get("status") != "legacy_payload_validation_required":
        return {
            "status": "blocked_namespace",
            "task_id": task_id,
            "namespace_resolution": resolution,
            "recollection_authorized": False,
        }

    intent_run_id = _intent_run_id(task_id)
    result_run_id = _result_run_id(task_id)
    intent_tag = f"wordstat-{intent_run_id}"
    result_tag = f"wordstat-{result_run_id}"
    expected_intent_assets = {
        f"wordstat-task-{task_id}.intent.json",
        f"wordstat-task-{task_id}.intent.json.manifest.json",
    }
    csv_name = f"wordstat-task-{task_id}.csv"
    binding_name = _result_binding_name(task_id)
    expected_result_assets = {
        csv_name, f"{csv_name}.manifest.json", binding_name,
    }
    if _asset_names(repo, intent_tag, command_runner) != expected_intent_assets:
        return {
            "status": "blocked_incomplete_intent",
            "task_id": task_id,
            "recollection_authorized": False,
        }
    if _asset_names(repo, result_tag, command_runner) != expected_result_assets:
        return {
            "status": "blocked_incomplete_result",
            "task_id": task_id,
            "recollection_authorized": False,
        }

    with tempfile.TemporaryDirectory(prefix="wordstat-legacy-recovery-inspect-") as directory:
        root = Path(directory)
        marker_path = _verify_intent(repo, task_id, root / "intent", runner=command_runner)
        try:
            marker = json.loads(marker_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"Legacy task intent marker is unreadable for {task_id}") from exc
        if not isinstance(marker, dict) or marker.get("schema_version") != 3:
            return {
                "status": "blocked_provenance_missing",
                "task_id": task_id,
                "recollection_authorized": False,
            }
        provenance = _valid_task_provenance(marker.get("provenance"), task_id)

        intent_identities = _inventory_asset_identities(
            inventory, intent_tag, expected_intent_assets,
        )
        result_identities = _inventory_asset_identities(
            inventory, result_tag,
            {csv_name, f"{csv_name}.manifest.json"},
        )
        csv_path = download_partition(
            repo, result_run_id, root / "result", runner=command_runner,
            allow_additional_assets=True,
            expected_asset_identities=result_identities,
        )
        if csv_path.name != csv_name or not csv_path.is_file() or csv_path.is_symlink():
            raise RuntimeError("Legacy task result CSV path is invalid")
        _verify_result_binding(repo, task_id, csv_path, provenance, command_runner)

        # A legacy ledger read must explicitly disable the historical
        # missing-checkpoint repair path. Any incomplete tail is blocked.
        events = _read_verified_ledger(
            repo, task_id, command_runner, include_raw=True,
            repair_missing_checkpoint=False, intent_run_id=intent_run_id,
        )
        anchors = _read_task_anchors(repo, task_id, command_runner)
        if len(anchors) != len(events):
            return {
                "status": "blocked_ledger_anchor_mismatch",
                "task_id": task_id,
                "ledger_sequence": len(events),
                "anchor_sequence": len(anchors),
                "recollection_authorized": False,
            }
        for sequence, (event, anchor) in enumerate(zip(events, anchors), 1):
            if (
                event.get("sequence") != sequence
                or anchor.get("sequence") != sequence
                or event.get("event_hash") != anchor.get("event_hash")
            ):
                return {
                    "status": "blocked_ledger_anchor_mismatch",
                    "task_id": task_id,
                    "first_mismatch_sequence": sequence,
                    "recollection_authorized": False,
                }

        csv_bytes = csv_path.read_bytes()
        result = {
            "status": "verified_result_restorable",
            "task_id": task_id,
            "namespace": "legacy",
            "intent_tag": intent_tag,
            "result_tag": result_tag,
            "csv_size_bytes": len(csv_bytes),
            "csv_sha256": hashlib.sha256(csv_bytes).hexdigest(),
            "provenance": provenance,
            "ledger_sequence": len(events),
            "recollection_authorized": False,
        }

    if _asset_names(repo, intent_tag, command_runner) != expected_intent_assets:
        raise RuntimeError("Legacy task intent Release inventory changed during inspection")
    if _asset_names(repo, result_tag, command_runner) != expected_result_assets:
        raise RuntimeError("Legacy task result Release inventory changed during inspection")
    final_inventory = fetch_task_release_inventory(repo, runner=command_runner)
    if final_inventory != inventory:
        raise RuntimeError(
            "Task Release inventory changed during legacy recovery inspection; "
            "no recovery or recollection decision is safe"
        )
    return result
