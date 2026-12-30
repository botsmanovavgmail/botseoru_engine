"""Read-only verification of a semantic-expansion batch's terminal journal state."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any

from scripts.storage.queue_journal_schema import verify_queue_event_chain
from scripts.storage.task_recovery import task_collection_run_id

_ZERO_HASH = "0" * 64
_REQUIRED_TABLES = {
    "pipeline_runs",
    "pipeline_events",
    "semantic_expansion_tasks",
    "semantic_expansion_batch_tasks",
    "semantic_expansion_queue_journal_cursors",
}
_OUTCOMES = {"restored", "collected", "failed", "pending"}


def _blocked(reason: str, **details: Any) -> dict:
    return {"status": "blocked", "reason": reason, **details}


def _summary(rows: list[dict]) -> tuple[dict, str, int]:
    counts: dict[str, int] = {}
    for row in rows:
        counts[row["outcome"]] = counts.get(row["outcome"], 0) + 1
    total = sum(counts.values())
    succeeded = counts.get("restored", 0) + counts.get("collected", 0)
    failed = counts.get("failed", 0)
    if total == 0:
        status = "failed"
    elif succeeded == total:
        status = "succeeded"
    elif succeeded == 0 and failed == total:
        status = "failed"
    else:
        status = "partial"
    return counts, status, total


def _read_only_connection(path: Path) -> sqlite3.Connection:
    # as_uri() percent-encodes spaces, #, ?, and other URI-significant chars.
    uri = path.resolve().as_uri() + "?mode=ro"
    db = sqlite3.connect(uri, uri=True, timeout=5)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    return db


def inspect_batch_terminal_state(
    db_path: str | Path,
    batch_run_id: str,
    expected_task_ids: list[str],
    events: list[dict],
    *,
    expected_outcomes: dict[str, str] | None = None,
) -> dict:
    """Classify a batch using a read-only registry view and a verified full stream.

    This function never creates a database/schema, replays events, repairs rows,
    imports partitions, or appends a journal event. Partition provenance remains
    the responsibility of the partitioned lifecycle caller.
    """
    if not isinstance(batch_run_id, str) or not batch_run_id:
        return _blocked("invalid_batch_run_id")
    if (
        not isinstance(expected_task_ids, list)
        or not expected_task_ids
        or any(not isinstance(item, str) or not item for item in expected_task_ids)
        or len(expected_task_ids) != len(set(expected_task_ids))
    ):
        return _blocked("invalid_expected_task_manifest")
    if not isinstance(events, list):
        return _blocked("invalid_event_stream")
    if expected_outcomes is not None and (
        not isinstance(expected_outcomes, dict)
        or set(expected_outcomes) - set(expected_task_ids)
        or any(value not in {"restored", "collected", "failed"} for value in expected_outcomes.values())
    ):
        return _blocked("invalid_expected_outcomes")

    path = Path(db_path)
    if not path.is_file():
        return _blocked("registry_file_missing")

    db = None
    try:
        db = _read_only_connection(path)
        db.execute("BEGIN")
        tables = {
            row["name"] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        missing = sorted(_REQUIRED_TABLES - tables)
        if missing:
            return _blocked("required_schema_missing", missing_tables=missing)

        task_rows = db.execute(
            f"SELECT task_id, region_id FROM semantic_expansion_tasks "
            f"WHERE task_id IN ({','.join('?' for _ in expected_task_ids)})",
            expected_task_ids,
        ).fetchall()
        if len(task_rows) != len(expected_task_ids):
            return _blocked("expected_task_missing")
        regions = {str(row["region_id"]) for row in task_rows}
        if len(regions) != 1:
            return _blocked("batch_region_not_unique")
        stream_id = f"semantic-expansion-region-{next(iter(regions))}"

        try:
            verify_queue_event_chain(events, stream_id=stream_id)
        except Exception as exc:
            return _blocked("event_chain_invalid", diagnostic=str(exc))

        created = [
            event for event in events
            if event["event_type"] == "batch_created"
            and isinstance(event.get("payload"), dict)
            and event["payload"].get("batch_run_id") == batch_run_id
        ]
        if len(created) != 1:
            return _blocked("batch_created_event_count_mismatch", count=len(created))
        created_event = created[0]
        if (
            set(created_event["payload"]) != {"batch_run_id", "task_ids"}
            or created_event["payload"]["task_ids"] != expected_task_ids
            or created_event["stream_id"] != stream_id
            or created_event["precondition"] != {
                "task_status_in": ["pending", "queued", "failed", "collected"],
                "batch_id_absent_or_same_task_set": True,
            }
        ):
            return _blocked("batch_created_event_mismatch")

        parent_rows = db.execute(
            "SELECT stage, status, finished_at, error_summary FROM pipeline_runs WHERE run_id=?",
            (batch_run_id,),
        ).fetchall()
        if len(parent_rows) != 1 or parent_rows[0]["stage"] != "semantic_expansion_batch":
            return _blocked("batch_parent_missing_or_invalid")
        parent = dict(parent_rows[0])

        actual_rows = [
            dict(row) for row in db.execute(
                "SELECT task_id, task_run_id, outcome, recorded_at "
                "FROM semantic_expansion_batch_tasks WHERE batch_run_id=? ORDER BY task_id",
                (batch_run_id,),
            ).fetchall()
        ]
        if [row["task_id"] for row in actual_rows] != sorted(expected_task_ids):
            return _blocked("batch_association_manifest_mismatch")

        state = {
            task_id: {
                "task_id": task_id,
                "task_run_id": None,
                "outcome": "pending",
                "recorded_at": created_event["recorded_at"],
            }
            for task_id in expected_task_ids
        }
        target_outcomes = []
        target_finalizations = []
        finalized = False
        target_event_ids = {created_event["event_id"]}
        for event in events:
            payload = event.get("payload")
            if not isinstance(payload, dict) or payload.get("batch_run_id") != batch_run_id:
                continue
            if event["event_type"] != "batch_created":
                if event["sequence"] <= created_event["sequence"]:
                    return _blocked("batch_transition_precedes_creation")
                if event["event_id"] in target_event_ids:
                    return _blocked("duplicate_batch_transition_event_id")
                target_event_ids.add(event["event_id"])
            if event["event_type"] not in {"batch_created", "task_outcome_recorded", "batch_finalized"}:
                return _blocked("unknown_batch_transition_event")
            if event["event_type"] == "task_outcome_recorded":
                if finalized:
                    return _blocked("task_outcome_after_finalization")
                required = {
                    "batch_run_id", "task_id", "outcome", "task_run_id",
                    "error", "update_task_status",
                }
                if set(payload) != required:
                    return _blocked("task_outcome_payload_invalid")
                task_id = payload["task_id"]
                outcome = payload["outcome"]
                if task_id not in state or outcome not in _OUTCOMES:
                    return _blocked("task_outcome_outside_manifest_or_invalid")
                if (
                    type(payload["update_task_status"]) is not bool
                    or (payload["error"] is not None and not isinstance(payload["error"], str))
                    or event["stream_id"] != stream_id
                    or set(event["precondition"]) != {"previous_outcome", "previous_recorded_at"}
                ):
                    return _blocked("task_outcome_fields_invalid")
                current = state[task_id]
                if (
                    event["precondition"]["previous_outcome"] != current["outcome"]
                    or event["precondition"]["previous_recorded_at"] != current["recorded_at"]
                ):
                    return _blocked("task_outcome_precondition_mismatch")
                expected_child = task_collection_run_id(task_id) if outcome in {"restored", "collected"} else None
                if payload["task_run_id"] != expected_child:
                    return _blocked("task_outcome_child_run_mismatch")
                current.update({
                    "task_run_id": expected_child,
                    "outcome": outcome,
                    "recorded_at": event["recorded_at"],
                })
                target_outcomes.append(event)
            elif event["event_type"] == "batch_finalized":
                if finalized:
                    return _blocked("duplicate_batch_finalization")
                finalized = True
                target_finalizations.append(event)
                if event["stream_id"] != stream_id:
                    return _blocked("batch_finalization_stream_mismatch")

        simulated_rows = sorted(state.values(), key=lambda row: row["task_id"])
        if simulated_rows != actual_rows:
            return _blocked("registry_associations_do_not_match_journal")
        if expected_outcomes is not None and any(
            state[task_id]["outcome"] != outcome
            for task_id, outcome in expected_outcomes.items()
        ):
            return _blocked("expected_outcome_mismatch")

        for row in simulated_rows:
            if row["outcome"] in {"restored", "collected"}:
                child = db.execute(
                    "SELECT stage, status FROM pipeline_runs WHERE run_id=?",
                    (row["task_run_id"],),
                ).fetchall()
                if len(child) != 1 or child[0]["stage"] != "wordstat_collection" or child[0]["status"] != "succeeded":
                    return _blocked("successful_child_run_not_verified", task_id=row["task_id"])

        finish_rows = [
            dict(row) for row in db.execute(
                "SELECT event_id, message, details_json, created_at FROM pipeline_events "
                "WHERE run_id=? AND event_type='semantic_expansion_batch_finished' ORDER BY event_id",
                (batch_run_id,),
            ).fetchall()
        ]
        counts, status, total = _summary(simulated_rows)
        summary = (
            f"tasks={total}; restored={counts.get('restored', 0)}; "
            f"collected={counts.get('collected', 0)}; failed={counts.get('failed', 0)}; "
            f"pending={counts.get('pending', 0)}"
        )
        expected_message = f"Semantic expansion batch {status}: {summary}"
        fingerprint = hashlib.sha256(
            json.dumps(simulated_rows, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        if target_finalizations:
            final_event = target_finalizations[0]
            payload = final_event["payload"]
            if (
                set(payload) != {"batch_run_id", "counts", "status", "total", "outcome_fingerprint"}
                or payload.get("counts") != counts
                or payload.get("status") != status
                or type(payload.get("total")) is not int
                or payload.get("total") != total
                or payload.get("outcome_fingerprint") != fingerprint
                or final_event.get("precondition") != {"outcome_fingerprint": fingerprint}
            ):
                return _blocked("batch_finalization_payload_mismatch")
            if len(finish_rows) != 1:
                return _blocked("registry_finish_event_count_mismatch", count=len(finish_rows))
            finish = finish_rows[0]
            expected_error = None if status == "succeeded" else summary
            if (
                parent["status"] != status
                or parent["finished_at"] != final_event["recorded_at"]
                or parent["error_summary"] != expected_error
                or finish["message"] != expected_message
                or finish["details_json"] != json.dumps(counts, sort_keys=True)
                or finish["created_at"] != final_event["recorded_at"]
            ):
                return _blocked("registry_terminal_state_mismatch")
        else:
            if parent["status"] != "running" or parent["finished_at"] is not None or finish_rows:
                return _blocked("terminal_registry_without_journal_finalization")

        cursor_rows = db.execute(
            "SELECT sequence, event_hash FROM semantic_expansion_queue_journal_cursors WHERE stream_id=?",
            (stream_id,),
        ).fetchall()
        if len(cursor_rows) > 1:
            return _blocked("duplicate_queue_cursor")
        if cursor_rows:
            cursor_sequence = cursor_rows[0]["sequence"]
            cursor_hash = cursor_rows[0]["event_hash"]
        else:
            cursor_sequence, cursor_hash = 0, _ZERO_HASH
        if type(cursor_sequence) is not int or cursor_sequence < 0 or cursor_sequence > len(events):
            return _blocked("queue_cursor_sequence_invalid")
        expected_cursor_hash = events[cursor_sequence - 1]["event_hash"] if cursor_sequence else _ZERO_HASH
        if cursor_hash != expected_cursor_hash:
            return _blocked("queue_cursor_hash_mismatch")

        required_sequence = max(
            [created_event["sequence"]] + [event["sequence"] for event in target_outcomes]
        )
        if cursor_sequence < required_sequence:
            return _blocked("queue_cursor_lags_batch_events", cursor_sequence=cursor_sequence)
        if target_finalizations:
            if cursor_sequence < target_finalizations[0]["sequence"]:
                return _blocked("queue_cursor_lags_finalization", cursor_sequence=cursor_sequence)
            return {
                "status": "already_finalized_verified",
                "batch_run_id": batch_run_id,
                "stream_id": stream_id,
                "cursor_sequence": cursor_sequence,
                "finalization_sequence": target_finalizations[0]["sequence"],
                "counts": counts,
                "total": total,
                "outcome_fingerprint": fingerprint,
            }
        return {
            "status": "not_finalized_ready",
            "batch_run_id": batch_run_id,
            "stream_id": stream_id,
            "cursor_sequence": cursor_sequence,
            "counts": counts,
            "total": total,
            "outcome_fingerprint": fingerprint,
        }
    except Exception as exc:
        return _blocked("verification_error", diagnostic=f"{type(exc).__name__}: {exc}")
    finally:
        if db is not None:
            db.close()
