"""Read-only cross-checks for registry snapshots and independent durable histories."""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from pathlib import Path
from typing import Callable

_ZERO_HASH = "0" * 64
_HASH = re.compile(r"^[0-9a-f]{64}$")
_CURSOR_TABLE = "semantic_expansion_queue_journal_cursors"
_BATCH_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")
_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")


def _discover_durable_task_ids(repo: str, runner: Callable) -> set[str]:
    """Discover standalone durable task intents as well as registry-backed tasks."""
    from scripts.storage.github_release_store import _run

    releases_raw = _run(
        ["gh", "api", "--paginate", "--slurp",
         f"repos/{repo}/releases?per_page=100"],
        runner,
    )
    intent_refs_raw = _run(
        ["gh", "api", "--paginate", "--slurp",
         f"repos/{repo}/git/matching-refs/tags/wordstat-TASK-INTENT-"],
        runner,
    )
    anchor_refs_raw = _run(
        ["gh", "api", "--paginate", "--slurp",
         f"repos/{repo}/git/matching-refs/tags/wordstat-ledger-anchors-"],
        runner,
    )
    try:
        release_pages = json.loads(releases_raw)
        intent_ref_pages = json.loads(intent_refs_raw)
        anchor_ref_pages = json.loads(anchor_refs_raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("GitHub returned invalid durable task intent inventory") from exc

    def flatten(value, description):
        if not isinstance(value, list):
            raise RuntimeError(f"GitHub {description} inventory must be an array")
        if value and all(isinstance(page, list) for page in value):
            return [item for page in value for item in page]
        return value

    releases = flatten(release_pages, "Release")
    intent_refs = flatten(intent_ref_pages, "task intent tag reference")
    anchor_refs = flatten(anchor_ref_pages, "task anchor tag reference")
    prefix = "wordstat-TASK-INTENT-"
    anchor_prefix = "wordstat-ledger-anchors-"
    release_tags = set()
    anchor_release_tags = set()
    task_ids = set()
    for release in releases:
        if not isinstance(release, dict):
            raise RuntimeError("GitHub durable task Release inventory has an invalid entry")
        tag = release.get("tag_name")
        if not isinstance(tag, str):
            raise RuntimeError("GitHub durable Release inventory has an invalid tag name")
        if tag.startswith(anchor_prefix):
            suffix = tag[len(anchor_prefix):]
            if not re.fullmatch(r"[0-9a-f]{32}", suffix):
                raise RuntimeError("GitHub contains an invalid task request anchor tag")
            if release.get("draft") or release.get("prerelease"):
                raise RuntimeError(f"task request anchor Release is not published: {tag}")
            release_id = release.get("id")
            if (isinstance(release_id, bool) or not isinstance(release_id, int)
                    or release_id <= 0 or tag in anchor_release_tags):
                raise RuntimeError(f"task request anchor Release has invalid identity: {tag}")
            anchor_release_tags.add(tag)
            continue
        if not tag.startswith(prefix):
            continue
        task_id = tag[len(prefix):]
        if not _TASK_ID.fullmatch(task_id):
            raise RuntimeError("GitHub contains an invalid durable task intent tag")
        if release.get("draft") or release.get("prerelease"):
            raise RuntimeError(f"durable task intent Release is not published: {tag}")
        release_id = release.get("id")
        if (isinstance(release_id, bool) or not isinstance(release_id, int)
                or release_id <= 0):
            raise RuntimeError(f"durable task intent Release has no immutable ID: {tag}")
        if tag in release_tags or task_id in task_ids:
            raise RuntimeError(f"duplicate durable task intent identity: {task_id}")
        release_tags.add(tag)
        task_ids.add(task_id)

    ref_tags = set()
    for ref in intent_refs:
        if not isinstance(ref, dict) or not isinstance(ref.get("ref"), str):
            raise RuntimeError("GitHub durable task intent tag inventory has an invalid entry")
        value = ref["ref"]
        if not value.startswith("refs/tags/"):
            raise RuntimeError("GitHub returned an unexpected durable task intent ref")
        tag = value[len("refs/tags/"):]
        if tag.startswith(prefix):
            ref_tags.add(tag)
    if ref_tags != release_tags:
        raise RuntimeError(
            "durable task intent Release/tag mismatch; refusing snapshot verification"
        )

    anchor_ref_tags = set()
    for ref in anchor_refs:
        if not isinstance(ref, dict) or not isinstance(ref.get("ref"), str):
            raise RuntimeError("GitHub task request anchor tag inventory has an invalid entry")
        value = ref["ref"]
        if not value.startswith("refs/tags/"):
            raise RuntimeError("GitHub returned an unexpected task request anchor ref")
        tag = value[len("refs/tags/"):]
        if tag.startswith(anchor_prefix):
            if not re.fullmatch(re.escape(anchor_prefix) + r"[0-9a-f]{32}", tag):
                raise RuntimeError("GitHub contains an invalid task request anchor tag ref")
            anchor_ref_tags.add(tag)
    if anchor_ref_tags != anchor_release_tags:
        raise RuntimeError(
            "task request anchor Release/tag mismatch; refusing snapshot verification"
        )
    expected_anchor_tags = {
        anchor_prefix + hashlib.sha256(task_id.encode("utf-8")).hexdigest()[:32]
        for task_id in task_ids
    }
    if not anchor_release_tags.issubset(expected_anchor_tags):
        raise RuntimeError(
            "orphan task request anchor Release has no matching durable task intent; "
            "refusing snapshot verification"
        )
    return task_ids


def verify_registry_durable_histories(
    repo: str, database_path: str | Path, runner: Callable,
    *, require_queue_fully_replayed: bool = False,
) -> dict:
    """Verify queue cursors and task-ledger anchors without mutating any store.

    Restore may report a valid lagging cursor for subsequent replay. Snapshot
    publication must set require_queue_fully_replayed=True and fail closed
    until every represented regional stream is fully applied.
    """
    if type(require_queue_fully_replayed) is not bool:
        raise ValueError("require_queue_fully_replayed must be boolean")
    from scripts.storage.queue_journal_release_store import read_queue_events
    from scripts.storage.queue_journal_schema import verify_queue_event_chain
    from scripts.storage.task_request_anchor_store import verify_task_request_anchor
    from scripts.storage.task_result_store import (
        _read_verified_ledger,
        _read_verified_ledger_hash,
    )

    path = Path(database_path).resolve()
    uri = path.as_uri() + "?mode=ro"
    try:
        connection = sqlite3.connect(uri, uri=True)
        connection.row_factory = sqlite3.Row
        try:
            tables = {
                row[0] for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            if "semantic_expansion_tasks" not in tables:
                return {
                    "status": "unavailable",
                    "reason": "snapshot has no semantic_expansion_tasks table",
                    "task_count": 0,
                    "queue_stream_count": 0,
                    "queue_replay_required": 0,
                }
            rows = connection.execute(
                "SELECT task_id, region_id FROM semantic_expansion_tasks "
                "ORDER BY task_id"
            ).fetchall()
            tasks = {row["task_id"] for row in rows}
            regions = {str(row["region_id"]) for row in rows}
            cursors = {}
            if _CURSOR_TABLE in tables:
                for row in connection.execute(
                    "SELECT stream_id, sequence, event_hash "
                    f"FROM {_CURSOR_TABLE}"
                ):
                    cursors[row["stream_id"]] = (row["sequence"], row["event_hash"])
        finally:
            connection.close()
    except sqlite3.Error as exc:
        raise RuntimeError("could not inspect restored registry durable-history keys") from exc

    # Include standalone task intents, which have no semantic_expansion_tasks row.
    tasks.update(_discover_durable_task_ids(repo, runner))

    replay_required = 0
    for region_id in sorted(regions):
        stream_id = f"semantic-expansion-region-{region_id}"
        events = read_queue_events(repo, stream_id, runner=runner)
        verify_queue_event_chain(events, stream_id=stream_id)
        sequence, event_hash = cursors.get(stream_id, (0, _ZERO_HASH))
        if (type(sequence) is not int or sequence < 0
                or not isinstance(event_hash, str) or not _HASH.fullmatch(event_hash)):
            raise RuntimeError(f"invalid SQLite queue cursor for {stream_id}")
        if sequence > len(events):
            raise RuntimeError(
                f"SQLite queue cursor is ahead of durable history for {stream_id}"
            )
        expected_hash = events[sequence - 1]["event_hash"] if sequence else _ZERO_HASH
        if event_hash != expected_hash:
            raise RuntimeError(
                f"SQLite queue cursor diverges from durable history for {stream_id}"
            )
        if sequence < len(events):
            replay_required += 1
            if require_queue_fully_replayed:
                raise RuntimeError(
                    f"registry snapshot publication blocked: queue replay is required "
                    f"for {stream_id} (cursor={sequence}, durable_head={len(events)})"
                )
        # Successful outcomes are only trustworthy when the corresponding
        # enqueue definitions, lineage rows and source-observation provenance
        # still agree inside this exact read-only database snapshot.
        from scripts.storage.lineage_recovery_guard import (
            verify_successful_task_lineage,
        )
        verify_successful_task_lineage(database_path, events)

        # Queue outcomes are authoritative for task and batch associations.
        task_statuses = {}
        batch_created = {}
        batch_outcomes = {}
        batch_finalizations = {}
        for event in events:
            payload = event.get("payload") or {}
            if (event.get("event_type") in {
                    "tasks_enqueued", "approved_tasks_enqueued",
                    "batch_created", "task_outcome_recorded", "batch_finalized",
                } and not isinstance(payload, dict)):
                raise RuntimeError("durable queue event payload must be an object")
            if event.get("event_type") in {"tasks_enqueued", "approved_tasks_enqueued"}:
                region_id = payload.get("region_id")
                task_definitions = payload.get("tasks")
                stream_id = event.get("stream_id")
                if (isinstance(region_id, bool)
                        or not isinstance(region_id, (str, int))
                        or not str(region_id)
                        or not isinstance(task_definitions, list) or not task_definitions
                        or stream_id != f"semantic-expansion-region-{region_id}"):
                    raise RuntimeError("durable task-enqueue event has invalid regional identity")
                for definition in task_definitions:
                    if not isinstance(definition, dict):
                        raise RuntimeError("durable task-enqueue event contains an invalid task")
                    create_task = definition.get("create_task", True)
                    if type(create_task) is not bool:
                        raise RuntimeError("durable task-enqueue create_task flag must be boolean")
                    if not create_task:
                        continue
                    task_id = definition.get("task_id")
                    status = definition.get("status", "pending")
                    if (not isinstance(task_id, str) or not task_id
                            or status not in {
                                "pending", "queued", "collected", "filtered", "failed", "cancelled"
                            }):
                        raise RuntimeError("durable task-enqueue event has invalid task status identity")
                    previous_status = task_statuses.setdefault(task_id, status)
                    if previous_status != status:
                        raise RuntimeError(
                            f"durable enqueue events conflict on initial task status: {task_id}"
                        )
            elif event.get("event_type") == "batch_created":
                batch_run_id = payload.get("batch_run_id")
                task_ids = payload.get("task_ids")
                if (not isinstance(payload, dict)
                        or set(payload) != {"batch_run_id", "task_ids"}
                        or not isinstance(batch_run_id, str) or not _BATCH_ID.fullmatch(batch_run_id)
                        or not isinstance(task_ids, list) or not task_ids
                        or any(not isinstance(task_id, str) or not task_id for task_id in task_ids)
                        or len(task_ids) != len(set(task_ids))):
                    raise RuntimeError("durable batch-created event has invalid task identities")
                stream_id = event.get("stream_id")
                if not isinstance(stream_id, str) or not stream_id.startswith(
                    "semantic-expansion-region-"
                ):
                    raise RuntimeError("durable batch-created event has invalid regional stream")
                batch_definition = {"task_ids": set(task_ids), "stream_id": stream_id}
                if batch_run_id in batch_created and batch_created[batch_run_id] != batch_definition:
                    raise RuntimeError("durable batch-created events conflict on task membership")
                batch_created[batch_run_id] = batch_definition
            elif event.get("event_type") == "task_outcome_recorded":
                task_id = payload.get("task_id")
                outcome = payload.get("outcome")
                batch_run_id = payload.get("batch_run_id")
                if (not isinstance(payload, dict)
                        or set(payload) != {
                            "batch_run_id", "task_id", "outcome", "task_run_id",
                            "error", "update_task_status",
                        }
                        or not isinstance(batch_run_id, str)
                        or not _BATCH_ID.fullmatch(batch_run_id)
                        or not isinstance(task_id, str) or not task_id
                        or outcome not in {"restored", "collected", "failed", "pending"}
                        or (payload.get("task_run_id") is not None
                            and not isinstance(payload.get("task_run_id"), str))
                        or (payload.get("error") is not None
                            and not isinstance(payload.get("error"), str))
                        or type(payload.get("update_task_status")) is not bool
                        or not isinstance(event.get("recorded_at"), str)
                        or not event["recorded_at"]):
                    raise RuntimeError("durable task-outcome event has invalid payload")
                batch_outcomes[(batch_run_id, task_id)] = {
                    "outcome": outcome,
                    "task_run_id": payload.get("task_run_id"),
                    "recorded_at": event.get("recorded_at"),
                }
                if payload.get("update_task_status") is True:
                    if outcome in {"restored", "collected"}:
                        task_statuses[task_id] = "collected"
                    elif outcome == "failed":
                        task_statuses[task_id] = "failed"
            elif event.get("event_type") == "batch_finalized":
                batch_run_id = payload.get("batch_run_id")
                batch_status = payload.get("status")
                if (not isinstance(payload, dict)
                        or set(payload) != {
                            "batch_run_id", "counts", "status", "total",
                            "outcome_fingerprint",
                        }
                        or not isinstance(batch_run_id, str)
                        or not _BATCH_ID.fullmatch(batch_run_id)
                        or not isinstance(batch_status, str)
                        or type(payload.get("total")) is not int
                        or not isinstance(payload.get("counts"), dict)
                        or any(not isinstance(key, str) or type(value) is not int or value < 0
                               for key, value in payload["counts"].items())
                        or not isinstance(payload.get("outcome_fingerprint"), str)
                        or not _HASH.fullmatch(payload["outcome_fingerprint"])):
                    raise RuntimeError("durable batch-finalization event has invalid payload")
                if isinstance(batch_run_id, str) and batch_run_id:
                    if batch_run_id in batch_finalizations:
                        raise RuntimeError("duplicate durable batch-finalization event")
                    batch_finalizations[batch_run_id] = {
                        "status": batch_status,
                        "payload": payload,
                    }

        if task_statuses or batch_created or batch_outcomes or batch_finalizations:
            connection = sqlite3.connect(uri, uri=True)
            connection.row_factory = sqlite3.Row
            try:
                for task_id, expected_status in task_statuses.items():
                    row = connection.execute(
                        "SELECT status FROM semantic_expansion_tasks WHERE task_id=?",
                        (task_id,),
                    ).fetchone()
                    if row is None or row["status"] != expected_status:
                        raise RuntimeError(
                            "registry task status differs from durable queue outcome: "
                            f"{task_id} (expected={expected_status})"
                        )
                if batch_created or batch_outcomes or batch_finalizations:
                    table = connection.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' "
                        "AND name='semantic_expansion_batch_tasks'"
                    ).fetchone()
                    if table is None:
                        raise RuntimeError("registry is missing durable batch-task associations")
                for batch_run_id, definition in batch_created.items():
                    expected_task_ids = definition["task_ids"]
                    rows = connection.execute(
                        "SELECT task_id FROM semantic_expansion_batch_tasks "
                        "WHERE batch_run_id=?",
                        (batch_run_id,),
                    ).fetchall()
                    actual_task_ids = {row["task_id"] for row in rows}
                    if actual_task_ids != expected_task_ids:
                        raise RuntimeError(
                            "registry batch membership differs from durable creation event: "
                            f"{batch_run_id} (missing={len(expected_task_ids - actual_task_ids)}, "
                            f"extra={len(actual_task_ids - expected_task_ids)})"
                        )
                    task_rows = connection.execute(
                        "SELECT task_id, region_id FROM semantic_expansion_tasks "
                        f"WHERE task_id IN ({','.join('?' for _ in expected_task_ids)})",
                        sorted(expected_task_ids),
                    ).fetchall()
                    if ({row["task_id"] for row in task_rows} != expected_task_ids
                            or any(
                                f"semantic-expansion-region-{row['region_id']}"
                                != definition["stream_id"] for row in task_rows
                            )):
                        raise RuntimeError(
                            "registry batch task identities or regions differ from durable creation event: "
                            f"{batch_run_id}"
                        )
                for (batch_run_id, task_id), expected in batch_outcomes.items():
                    row = connection.execute(
                        "SELECT outcome, task_run_id, recorded_at "
                        "FROM semantic_expansion_batch_tasks "
                        "WHERE batch_run_id=? AND task_id=?",
                        (batch_run_id, task_id),
                    ).fetchone()
                    if (row is None or row["outcome"] != expected["outcome"]
                            or row["task_run_id"] != expected["task_run_id"]
                            or row["recorded_at"] != expected["recorded_at"]):
                        raise RuntimeError(
                            "registry batch-task association differs from durable queue outcome: "
                            f"{batch_run_id}/{task_id}"
                        )
                    if expected["outcome"] in {"restored", "collected"}:
                        child = connection.execute(
                            "SELECT stage, status FROM pipeline_runs WHERE run_id=?",
                            (expected["task_run_id"],),
                        ).fetchone()
                        if (child is None or child["stage"] != "wordstat_collection"
                                or child["status"] != "succeeded"):
                            raise RuntimeError(
                                "registry successful task is missing its succeeded child run: "
                                f"{batch_run_id}/{task_id}"
                            )
                for batch_run_id, finalization in batch_finalizations.items():
                    parent = connection.execute(
                        "SELECT stage, status FROM pipeline_runs WHERE run_id=?",
                        (batch_run_id,),
                    ).fetchone()
                    expected_status = finalization["status"]
                    if (parent is None or parent["stage"] != "semantic_expansion_batch"
                            or parent["status"] != expected_status):
                        raise RuntimeError(
                            "registry batch status differs from durable finalization event: "
                            f"{batch_run_id} (expected={expected_status})"
                        )
                    rows = [
                        dict(row) for row in connection.execute(
                            "SELECT task_id, task_run_id, outcome, recorded_at "
                            "FROM semantic_expansion_batch_tasks "
                            "WHERE batch_run_id=? ORDER BY task_id",
                            (batch_run_id,),
                        ).fetchall()
                    ]
                    counts = {}
                    for row in rows:
                        counts[row["outcome"]] = counts.get(row["outcome"], 0) + 1
                    total = sum(counts.values())
                    succeeded = counts.get("restored", 0) + counts.get("collected", 0)
                    failed = counts.get("failed", 0)
                    actual_status = (
                        "failed" if total == 0 or (succeeded == 0 and failed == total)
                        else "succeeded" if succeeded == total
                        else "partial"
                    )
                    fingerprint = hashlib.sha256(
                        json.dumps(rows, sort_keys=True, separators=(",", ":")).encode("utf-8")
                    ).hexdigest()
                    payload = finalization["payload"]
                    if (payload.get("counts") != counts
                            or type(payload.get("total")) is not int
                            or payload.get("total") != total
                            or payload.get("status") != actual_status
                            or payload.get("outcome_fingerprint") != fingerprint):
                        raise RuntimeError(
                            "registry batch outcomes differ from durable finalization fingerprint: "
                            f"{batch_run_id}"
                        )
            finally:
                connection.close()

    request_reservations = {}
    for task_id in sorted(tasks):
        ledger = _read_verified_ledger(repo, task_id, runner)
        sequence = len(ledger)
        event_hash = (
            _read_verified_ledger_hash(repo, task_id, runner)
            if sequence else _ZERO_HASH
        )
        verify_task_request_anchor(repo, task_id, sequence, event_hash, runner=runner)
        for event in ledger:
            request_id = event["request_id"]
            reservation = (task_id, event["service"], float(event["requested_at"]))
            previous = request_reservations.setdefault(request_id, reservation)
            if previous != reservation:
                raise RuntimeError(
                    f"durable task ledgers conflict on API request reservation: {request_id}"
                )

    if request_reservations:
        connection = sqlite3.connect(uri, uri=True)
        connection.row_factory = sqlite3.Row
        try:
            table = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='api_request_log'"
            ).fetchone()
            if table is None:
                raise RuntimeError("registry is missing API request reservations from durable task ledgers")
            for request_id, (task_id, service, requested_at) in request_reservations.items():
                row = connection.execute(
                    "SELECT service, requested_at FROM api_request_log WHERE request_id=?",
                    (request_id,),
                ).fetchone()
                if (row is None or row["service"] != service
                        or float(row["requested_at"]) != requested_at):
                    raise RuntimeError(
                        "registry API request reservation differs from durable task ledger: "
                        f"{request_id}"
                    )
        finally:
            connection.close()

    return {
        "status": "verified",
        "task_count": len(tasks),
        "queue_stream_count": len(regions),
        "queue_replay_required": replay_required,
    }
