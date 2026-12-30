"""Additive registry helpers linking package runs to stable per-task runs.

A task can be recovered in a later package, so the relationship is many-to-many:
the task's deterministic child run remains stable while each package records
its own attempt/recovery association. Every selected task is recorded as pending
at batch creation, before external work begins.
"""
from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path

from common.database import connect, initialize_database
from scripts.storage.task_recovery import task_collection_run_id
from scripts.storage.queue_journal_release_store import read_queue_events as _read_queue_events

_BATCH_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def ensure_batch_task_schema(db_path: str | Path) -> None:
    initialize_database(db_path)
    with connect(db_path) as db:
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS semantic_expansion_batch_tasks (
                batch_run_id TEXT NOT NULL REFERENCES pipeline_runs(run_id),
                task_id TEXT NOT NULL REFERENCES semantic_expansion_tasks(task_id),
                task_run_id TEXT REFERENCES pipeline_runs(run_id),
                outcome TEXT NOT NULL CHECK(outcome IN ('restored','collected','failed','pending')),
                recorded_at TEXT NOT NULL,
                PRIMARY KEY(batch_run_id, task_id),
                CHECK (
                    (outcome IN ('restored','collected') AND task_run_id IS NOT NULL)
                    OR (outcome IN ('failed','pending') AND task_run_id IS NULL)
                )
            )
            """
        )
        db.execute(
            "CREATE INDEX IF NOT EXISTS idx_semantic_batch_tasks_task "
            "ON semantic_expansion_batch_tasks(task_id, recorded_at)"
        )


def _apply_batch_created_event(db, event: dict) -> None:
    if event.get("event_type") != "batch_created":
        raise ValueError("unexpected event type for batch creation")
    payload = event.get("payload")
    if not isinstance(payload, dict) or set(payload) != {"batch_run_id", "task_ids"}:
        raise ValueError("invalid batch-created event payload")
    batch_run_id = payload["batch_run_id"]
    task_ids = payload["task_ids"]
    if not isinstance(batch_run_id, str) or not _BATCH_ID.fullmatch(batch_run_id):
        raise ValueError("invalid batch ID in batch-created journal event")
    if (not isinstance(task_ids, list) or not task_ids
            or any(not isinstance(item, str) or not item for item in task_ids)
            or len(task_ids) != len(set(task_ids))):
        raise ValueError("invalid task list in batch-created journal event")
    expected_precondition = {
        "task_status_in": ["pending", "queued", "failed", "collected"],
        "batch_id_absent_or_same_task_set": True,
    }
    if event.get("precondition") != expected_precondition:
        raise ValueError("batch-created event precondition mismatch")
    task_states = {
        row["task_id"]: row["status"]
        for row in db.execute(
            "SELECT task_id, status FROM semantic_expansion_tasks "
            f"WHERE task_id IN ({','.join('?' for _ in task_ids)})",
            task_ids,
        ).fetchall()
    }
    missing = [task_id for task_id in task_ids if task_id not in task_states]
    if missing:
        raise ValueError(f"unknown semantic expansion task: {missing[0]}")
    region_rows = db.execute(
        f"SELECT DISTINCT region_id FROM semantic_expansion_tasks "
        f"WHERE task_id IN ({','.join('?' for _ in task_ids)})", task_ids,
    ).fetchall()
    if len(region_rows) != 1 or event.get("stream_id") != f"semantic-expansion-region-{region_rows[0]['region_id']}":
        raise ValueError("batch-created event stream does not match task region")
    terminal = [
        task_id for task_id, status in task_states.items()
        if status not in {"pending", "queued", "failed", "collected"}
    ]
    if terminal:
        raise ValueError(f"cannot add terminal semantic expansion task to batch: {terminal[0]}")
    active = db.execute(
        "SELECT bt.task_id, bt.batch_run_id FROM semantic_expansion_batch_tasks bt "
        "JOIN pipeline_runs parent ON parent.run_id=bt.batch_run_id "
        f"WHERE bt.task_id IN ({','.join('?' for _ in task_ids)}) "
        "AND bt.batch_run_id<>? AND parent.stage='semantic_expansion_batch' "
        "AND parent.status='running'",
        (*task_ids, batch_run_id),
    ).fetchone()
    if active is not None:
        raise ValueError(
            f"semantic expansion task {active['task_id']} is already claimed "
            f"by running batch {active['batch_run_id']}"
        )
    db.execute(
        """
        INSERT OR IGNORE INTO pipeline_runs(
            run_id, stage, status, started_at, config_json
        ) VALUES (?, 'semantic_expansion_batch', 'running', ?, ?)
        """,
        (batch_run_id, event["recorded_at"], '{"source":"semantic_expansion_worker"}'),
    )
    row = db.execute(
        "SELECT stage, status FROM pipeline_runs WHERE run_id=?", (batch_run_id,)
    ).fetchone()
    if row is None or row["stage"] != "semantic_expansion_batch":
        raise ValueError("batch run ID already belongs to a different pipeline stage")
    if row["status"] != "running":
        raise ValueError("cannot add tasks to a finalized batch")
    existing = {
        item["task_id"] for item in db.execute(
            "SELECT task_id FROM semantic_expansion_batch_tasks WHERE batch_run_id=?",
            (batch_run_id,),
        ).fetchall()
    }
    if existing and existing != set(task_ids):
        raise ValueError("batch run ID already belongs to a different task set")
    for task_id in task_ids:
        db.execute(
            """
            INSERT OR IGNORE INTO semantic_expansion_batch_tasks(
                batch_run_id, task_id, task_run_id, outcome, recorded_at
            ) VALUES (?, ?, NULL, 'pending', ?)
            """,
            (batch_run_id, task_id, event["recorded_at"]),
        )
    registered = {
        row["task_id"] for row in db.execute(
            "SELECT task_id FROM semantic_expansion_batch_tasks WHERE batch_run_id=?",
            (batch_run_id,),
        ).fetchall()
    }
    if registered != set(task_ids):
        raise ValueError("batch run ID already belongs to a different task set")


def _verify_lineage_before_success_transition(db, events: list[dict], event: dict) -> None:
    """Recheck full lineage while queue replay holds SQLite's write reservation."""
    payload = event.get("payload") or {}
    must_verify = (
        event.get("event_type") == "task_outcome_recorded"
        and payload.get("outcome") in {"restored", "collected"}
    ) or (
        event.get("event_type") == "batch_finalized"
        and payload.get("status") == "succeeded"
    )
    if not must_verify:
        return
    from scripts.storage.lineage_recovery_guard import (
        verify_successful_task_lineage_in_connection,
    )
    result = verify_successful_task_lineage_in_connection(db, events)
    if result.get("status") != "verified":
        raise RuntimeError("successful task lineage could not be verified")


def _apply_queue_event(db, event: dict) -> None:
    if event["event_type"] in {"tasks_enqueued", "approved_tasks_enqueued"}:
        from scripts.storage.queue_journal_enqueue import apply_task_enqueue_event
        apply_task_enqueue_event(db, event)
        return
    handlers = {
        "batch_created": _apply_batch_created_event,
        "task_outcome_recorded": _apply_task_outcome_event,
        "batch_finalized": _apply_batch_finalized_event,
    }
    handler = handlers.get(event["event_type"])
    if handler is None:
        raise ValueError(f"unsupported semantic queue journal event: {event['event_type']}")
    handler(db, event)


def create_batch_run(db_path: str | Path, batch_run_id: str, task_ids: list[str],
                     repo: str = "Metallianoru/scripts") -> None:
    if not isinstance(batch_run_id, str) or not _BATCH_ID.fullmatch(batch_run_id):
        raise ValueError("invalid batch_run_id")
    if (not isinstance(task_ids, list) or not task_ids
            or any(not isinstance(task_id, str) or not task_id for task_id in task_ids)
            or len(task_ids) != len(set(task_ids))):
        raise ValueError("batch must contain a non-empty unique string task list")
    ensure_batch_task_schema(db_path)
    with connect(db_path) as db:
        task_rows = db.execute(
            f"SELECT task_id, region_id, status FROM semantic_expansion_tasks "
            f"WHERE task_id IN ({','.join('?' for _ in task_ids)})",
            task_ids,
        ).fetchall()
        if len(task_rows) != len(task_ids):
            found = {row["task_id"] for row in task_rows}
            missing = next(task_id for task_id in task_ids if task_id not in found)
            raise ValueError(f"unknown semantic expansion task: {missing}")
        invalid = [row["task_id"] for row in task_rows
                   if row["status"] not in {"pending", "queued", "failed", "collected"}]
        if invalid:
            raise ValueError(f"cannot add terminal semantic expansion task to batch: {invalid[0]}")
        regions = {row["region_id"] for row in task_rows}
        existing_batch = db.execute(
            "SELECT stage, status FROM pipeline_runs WHERE run_id=?", (batch_run_id,)
        ).fetchone()
        if existing_batch is not None:
            if existing_batch["stage"] != "semantic_expansion_batch":
                raise ValueError("batch run ID already belongs to a different pipeline stage")
            if existing_batch["status"] != "running":
                raise ValueError("cannot reuse a finalized batch run ID")
            existing_ids = {
                row["task_id"] for row in db.execute(
                    "SELECT task_id FROM semantic_expansion_batch_tasks WHERE batch_run_id=?",
                    (batch_run_id,),
                ).fetchall()
            }
            if existing_ids and existing_ids != set(task_ids):
                raise ValueError("batch run ID already belongs to a different task set")
        active = db.execute(
            "SELECT bt.task_id, bt.batch_run_id FROM semantic_expansion_batch_tasks bt "
            "JOIN pipeline_runs parent ON parent.run_id=bt.batch_run_id "
            f"WHERE bt.task_id IN ({','.join('?' for _ in task_ids)}) "
            "AND bt.batch_run_id<>? AND parent.stage='semantic_expansion_batch' "
            "AND parent.status='running'",
            (*task_ids, batch_run_id),
        ).fetchone()
        if active is not None:
            raise ValueError(
                f"semantic expansion task {active['task_id']} is already claimed "
                f"by running batch {active['batch_run_id']}"
            )
    if len(regions) != 1:
        raise ValueError("a durable batch must contain tasks from exactly one region")
    region_id = str(next(iter(regions)))
    stream_id = f"semantic-expansion-region-{region_id}"
    from scripts.storage.queue_journal_service import append_and_replay_queue_event

    append_and_replay_queue_event(
        db_path=db_path,
        repo=repo,
        stream_id=stream_id,
        event_id=f"batch-created:{batch_run_id}",
        event_type="batch_created",
        payload={"batch_run_id": batch_run_id, "task_ids": list(task_ids)},
        precondition={"task_status_in": ["pending", "queued", "failed", "collected"],
                      "batch_id_absent_or_same_task_set": True},
        apply_event=_apply_queue_event,
    )

def _apply_task_outcome_event(db, event: dict) -> None:
    if event.get("event_type") != "task_outcome_recorded":
        raise ValueError("unexpected event type for task outcome")
    payload = event.get("payload")
    required_payload = {
        "batch_run_id", "task_id", "outcome", "task_run_id", "error",
        "update_task_status",
    }
    if not isinstance(payload, dict) or set(payload) != required_payload:
        raise ValueError("invalid task-outcome event payload")
    batch_run_id = payload["batch_run_id"]
    task_id = payload["task_id"]
    outcome = payload["outcome"]
    if not isinstance(batch_run_id, str) or not _BATCH_ID.fullmatch(batch_run_id):
        raise ValueError("invalid batch ID in task-outcome event")
    if not isinstance(task_id, str) or not task_id:
        raise ValueError("invalid task ID in task-outcome event")
    if outcome not in {"restored", "collected", "failed", "pending"}:
        raise ValueError("invalid task outcome in journal event")
    if type(payload["update_task_status"]) is not bool:
        raise ValueError("task-outcome update_task_status must be boolean")
    if payload["error"] is not None and not isinstance(payload["error"], str):
        raise ValueError("task-outcome error must be a string or null")
    expected = event.get("precondition")
    if (not isinstance(expected, dict)
            or set(expected) != {"previous_outcome", "previous_recorded_at"}
            or expected.get("previous_outcome") not in {"restored", "collected", "failed", "pending"}
            or not isinstance(expected.get("previous_recorded_at"), str)
            or not expected["previous_recorded_at"]):
        raise ValueError("invalid task-outcome event precondition")
    parent = db.execute(
        "SELECT stage, status FROM pipeline_runs WHERE run_id=?", (batch_run_id,)
    ).fetchone()
    if parent is None or parent["stage"] != "semantic_expansion_batch":
        raise ValueError("batch run does not exist")
    if parent["status"] != "running":
        raise ValueError("cannot record a task outcome after batch finalization")
    association = db.execute(
        "SELECT task_run_id, outcome, recorded_at FROM semantic_expansion_batch_tasks "
        "WHERE batch_run_id=? AND task_id=?", (batch_run_id, task_id)
    ).fetchone()
    if association is None:
        raise ValueError("task is not registered in this batch")
    task_region = db.execute(
        "SELECT region_id FROM semantic_expansion_tasks WHERE task_id=?", (task_id,)
    ).fetchone()
    if task_region is None or event.get("stream_id") != f"semantic-expansion-region-{task_region['region_id']}":
        raise ValueError("task-outcome event stream does not match task region")
    if (association["outcome"] != expected["previous_outcome"]
            or association["recorded_at"] != expected["previous_recorded_at"]):
        raise ValueError("batch task outcome precondition changed; refusing overwrite")
    task_run_id = payload.get("task_run_id")
    if outcome in {"restored", "collected"}:
        child = db.execute(
            "SELECT stage, status FROM pipeline_runs WHERE run_id=?", (task_run_id,)
        ).fetchone()
        if (task_run_id != task_collection_run_id(task_id) or child is None
                or child["stage"] != "wordstat_collection" or child["status"] != "succeeded"):
            raise ValueError("successful task pipeline run must be imported and succeeded before linking")
    elif task_run_id is not None:
        raise ValueError("non-success task outcome cannot reference a child run")

    db.execute(
        "UPDATE semantic_expansion_batch_tasks SET task_run_id=?, outcome=?, recorded_at=? "
        "WHERE batch_run_id=? AND task_id=?",
        (task_run_id, outcome, event["recorded_at"], batch_run_id, task_id),
    )
    if payload.get("update_task_status"):
        task = db.execute(
            "SELECT status FROM semantic_expansion_tasks WHERE task_id=?", (task_id,)
        ).fetchone()
        if task is None:
            raise ValueError(f"unknown semantic expansion task: {task_id}")
        if outcome == "collected" or outcome == "restored":
            if task["status"] not in {"pending", "queued", "failed", "collected"}:
                raise ValueError(f"cannot mark terminal task status {task['status']} as collected")
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='collected', updated_at=?, last_error=NULL "
                "WHERE task_id=?", (event["recorded_at"], task_id)
            )
        elif outcome == "failed":
            if task["status"] not in {"pending", "queued", "failed"}:
                raise ValueError(f"cannot mark terminal task status {task['status']} as failed")
            db.execute(
                "UPDATE semantic_expansion_tasks SET status='failed', updated_at=?, last_error=? "
                "WHERE task_id=?", (event["recorded_at"], (payload.get("error") or "")[:1000] or None, task_id)
            )


def _record_task_outcome(db_path: str | Path, batch_run_id: str, task_id: str,
                         outcome: str, *, error: str | None = None,
                         update_task_status: bool = False,
                         repo: str = "Metallianoru/scripts") -> str | None:
    if outcome not in {"restored", "collected", "failed", "pending"}:
        raise ValueError("unsupported batch task outcome")
    if type(update_task_status) is not bool:
        raise ValueError("update_task_status must be boolean")
    if error is not None and not isinstance(error, str):
        raise ValueError("error must be a string or null")
    ensure_batch_task_schema(db_path)
    task_run_id = task_collection_run_id(task_id) if outcome in {"restored", "collected"} else None
    with connect(db_path) as db:
        parent = db.execute(
            "SELECT stage, status FROM pipeline_runs WHERE run_id=?", (batch_run_id,)
        ).fetchone()
        if parent is None or parent["stage"] != "semantic_expansion_batch":
            raise ValueError("batch run does not exist")
        if parent["status"] != "running":
            raise ValueError("cannot record a task outcome after batch finalization")
        association = db.execute(
            "SELECT task_run_id, outcome, recorded_at FROM semantic_expansion_batch_tasks "
            "WHERE batch_run_id=? AND task_id=?", (batch_run_id, task_id)
        ).fetchone()
        if association is None:
            raise ValueError("task is not registered in this batch")
        if association["outcome"] == outcome:
            if not update_task_status:
                if outcome not in {"restored", "collected"} or association["task_run_id"] == task_run_id:
                    return task_run_id
            else:
                task_state = db.execute(
                    "SELECT status FROM semantic_expansion_tasks WHERE task_id=?", (task_id,)
                ).fetchone()
                target_status = "collected" if outcome in {"restored", "collected"} else outcome
                if task_state is not None and task_state["status"] == target_status:
                    return task_run_id
        previous_outcome = association["outcome"]
        previous_recorded_at = association["recorded_at"]
        if task_run_id is not None and not db.execute(
            "SELECT 1 FROM pipeline_runs WHERE run_id=? AND stage='wordstat_collection' AND status='succeeded'",
            (task_run_id,),
        ).fetchone():
            raise ValueError("successful task pipeline run must be imported before linking")
    import hashlib
    event_key = "|".join((batch_run_id, task_id, previous_outcome,
                          previous_recorded_at, outcome, str(bool(update_task_status))))
    event_id = "task-outcome:" + hashlib.sha256(event_key.encode("utf-8")).hexdigest()
    from scripts.storage.queue_journal_service import append_and_replay_queue_event
    stream_id = f"semantic-expansion-region-{_task_region_id(db_path, task_id)}"
    payload = {"batch_run_id": batch_run_id, "task_id": task_id, "outcome": outcome,
               "task_run_id": task_run_id, "error": error,
               "update_task_status": update_task_status}
    # A failure's diagnostic text may change between an interrupted attempt and
    # its retry. The event identity intentionally describes the state transition,
    # not that volatile text. Once an event is durable, its original payload is
    # authoritative and must be reused byte-for-byte on retry.
    prior_events = _read_queue_events(repo, stream_id)
    prior_matches = [item for item in prior_events if item["event_id"] == event_id]
    if len(prior_matches) > 1:
        raise RuntimeError(f"duplicate queue journal event id: {event_id}")
    if prior_matches:
        prior = prior_matches[0]
        if (prior["event_type"] != "task_outcome_recorded"
                or prior["precondition"] != {
                    "previous_outcome": previous_outcome,
                    "previous_recorded_at": previous_recorded_at,
                }):
            raise RuntimeError("existing task outcome event conflicts with current transition")
        prior_payload = prior["payload"]
        stable_fields = ("batch_run_id", "task_id", "outcome", "task_run_id", "update_task_status")
        if any(prior_payload.get(key) != payload.get(key) for key in stable_fields):
            raise RuntimeError("existing task outcome event has conflicting transition data")
        payload = prior_payload
    append_and_replay_queue_event(
        db_path=db_path, repo=repo, stream_id=stream_id, event_id=event_id,
        event_type="task_outcome_recorded", payload=payload,
        precondition={"previous_outcome": previous_outcome,
                      "previous_recorded_at": previous_recorded_at},
        apply_event=_apply_queue_event,
        transaction_guard=_verify_lineage_before_success_transition,
    )
    return task_run_id


def _task_region_id(db_path: str | Path, task_id: str) -> str:
    with connect(db_path) as db:
        row = db.execute(
            "SELECT region_id FROM semantic_expansion_tasks WHERE task_id=?", (task_id,)
        ).fetchone()
    if row is None:
        raise ValueError(f"unknown semantic expansion task: {task_id}")
    return str(row["region_id"])


def update_batch_task_outcome(
    db_path: str | Path, batch_run_id: str, task_id: str, outcome: str,
    *, repo: str = "Metallianoru/scripts",
) -> str | None:
    """Journal and apply a pending/failed outcome or successful child link."""
    return _record_task_outcome(
        db_path, batch_run_id, task_id, outcome,
        update_task_status=False, repo=repo,
    )


def record_batch_task_success(
    db_path: str | Path, batch_run_id: str, task_id: str, outcome: str,
    *, repo: str = "Metallianoru/scripts",
) -> str:
    """Journal success only after the deterministic child run is imported and succeeded."""
    if outcome not in {"restored", "collected"}:
        raise ValueError("success outcome must be restored or collected")
    result = _record_task_outcome(
        db_path, batch_run_id, task_id, outcome, update_task_status=True, repo=repo,
    )
    assert result is not None
    return result


def record_batch_task_failure(
    db_path: str | Path, batch_run_id: str, task_id: str, error: str,
    *, repo: str = "Metallianoru/scripts",
) -> None:
    """Journal and atomically apply failure to both queue and batch association."""
    _record_task_outcome(
        db_path, batch_run_id, task_id, "failed", error=error,
        update_task_status=True, repo=repo,
    )

def link_task_run(
    db_path: str | Path,
    batch_run_id: str,
    task_id: str,
    outcome: str,
    *, repo: str = "Metallianoru/scripts",
) -> str:
    """Compatibility wrapper for callers recording a successfully imported task."""
    if outcome not in {"restored", "collected"}:
        raise ValueError("link_task_run requires a restored or collected outcome")
    task_run_id = update_batch_task_outcome(db_path, batch_run_id, task_id, outcome, repo=repo)
    assert task_run_id is not None
    return task_run_id


def _batch_summary_from_rows(rows: list[dict]) -> tuple[dict, str, int]:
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


def _apply_batch_finalized_event(db, event: dict) -> None:
    if event.get("event_type") != "batch_finalized":
        raise ValueError("unexpected event type for batch finalization")
    payload = event["payload"]
    batch_run_id = payload.get("batch_run_id")
    if not isinstance(batch_run_id, str) or not batch_run_id:
        raise ValueError("invalid batch ID in finalization event")
    required_payload = {"batch_run_id", "counts", "status", "total", "outcome_fingerprint"}
    if set(payload) != required_payload:
        raise ValueError("invalid batch-finalization event payload")
    if not isinstance(batch_run_id, str) or not _BATCH_ID.fullmatch(batch_run_id):
        raise ValueError("invalid batch ID in finalization event")
    rows = [
        dict(row) for row in db.execute(
            "SELECT task_id, task_run_id, outcome, recorded_at "
            "FROM semantic_expansion_batch_tasks WHERE batch_run_id=? ORDER BY task_id",
            (batch_run_id,),
        ).fetchall()
    ]
    regions = {
        row["region_id"] for row in db.execute(
            "SELECT DISTINCT t.region_id FROM semantic_expansion_batch_tasks bt "
            "JOIN semantic_expansion_tasks t ON t.task_id=bt.task_id "
            "WHERE bt.batch_run_id=?", (batch_run_id,),
        ).fetchall()
    }
    if len(regions) != 1 or event.get("stream_id") != f"semantic-expansion-region-{next(iter(regions))}":
        raise ValueError("batch-finalization event stream does not match task region")
    counts, status, total = _batch_summary_from_rows(rows)
    supplied_counts = payload.get("counts")
    if (not isinstance(supplied_counts, dict)
            or any(not isinstance(k, str) or type(v) is not int or v < 0
                   for k, v in supplied_counts.items())
            or type(payload.get("total")) is not int
            or not isinstance(payload.get("status"), str)):
        raise ValueError("invalid batch-finalization summary types")
    if counts != supplied_counts or status != payload.get("status") or total != payload.get("total"):
        raise ValueError("batch outcomes changed after finalization event was prepared")
    import hashlib
    fingerprint = hashlib.sha256(
        json.dumps(rows, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    if fingerprint != payload.get("outcome_fingerprint"):
        raise ValueError("batch outcome fingerprint mismatch")
    if (not isinstance(event.get("precondition"), dict)
            or set(event["precondition"]) != {"outcome_fingerprint"}
            or event["precondition"].get("outcome_fingerprint") != fingerprint):
        raise ValueError("batch finalization precondition mismatch")
    parent = db.execute(
        "SELECT stage, status FROM pipeline_runs WHERE run_id=?", (batch_run_id,)
    ).fetchone()
    if parent is None or parent["stage"] != "semantic_expansion_batch":
        raise ValueError("batch run does not exist")
    if parent["status"] != "running":
        raise ValueError("cannot overwrite an already finalized batch")
    summary = (
        f"tasks={total}; restored={counts.get('restored', 0)}; "
        f"collected={counts.get('collected', 0)}; failed={counts.get('failed', 0)}; "
        f"pending={counts.get('pending', 0)}"
    )
    message = f"Semantic expansion batch {status}: {summary}"
    details = json.dumps(counts, sort_keys=True)
    db.execute(
        "UPDATE pipeline_runs SET status=?, finished_at=?, error_summary=? WHERE run_id=?",
        (status, event["recorded_at"], None if status == "succeeded" else summary, batch_run_id),
    )
    existing = db.execute(
        "SELECT event_id FROM pipeline_events WHERE run_id=? "
        "AND event_type='semantic_expansion_batch_finished' "
        "ORDER BY event_id DESC LIMIT 1", (batch_run_id,)
    ).fetchone()
    if existing:
        raise ValueError("batch already has a finalization event in the registry")
    db.execute(
        "INSERT INTO pipeline_events(run_id,event_type,message,details_json,created_at) "
        "VALUES (?,'semantic_expansion_batch_finished',?,?,?)",
        (batch_run_id, message, details, event["recorded_at"]),
    )


def finalize_batch_run(
    db_path: str | Path, batch_run_id: str,
    repo: str = "Metallianoru/scripts",
) -> dict:
    """Journal and apply the batch summary from its durable per-task outcomes."""
    ensure_batch_task_schema(db_path)
    with connect(db_path) as db:
        parent = db.execute(
            "SELECT stage, status FROM pipeline_runs WHERE run_id=?", (batch_run_id,)
        ).fetchone()
        if parent is None or parent["stage"] != "semantic_expansion_batch":
            raise ValueError("batch run does not exist")
        rows = [
            dict(row) for row in db.execute(
                "SELECT task_id, task_run_id, outcome, recorded_at "
                "FROM semantic_expansion_batch_tasks WHERE batch_run_id=? ORDER BY task_id",
                (batch_run_id,),
            ).fetchall()
        ]
    counts, status, total = _batch_summary_from_rows(rows)
    import hashlib
    fingerprint = hashlib.sha256(
        json.dumps(rows, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    payload = {
        "batch_run_id": batch_run_id,
        "counts": counts,
        "status": status,
        "total": total,
        "outcome_fingerprint": fingerprint,
    }
    event_id = "batch-finalized:" + hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    with connect(db_path) as db:
        region_rows = db.execute(
            "SELECT DISTINCT t.region_id FROM semantic_expansion_batch_tasks bt "
            "JOIN semantic_expansion_tasks t ON t.task_id=bt.task_id "
            "WHERE bt.batch_run_id=?", (batch_run_id,)
        ).fetchall()
    regions = {row["region_id"] for row in region_rows}
    if len(regions) != 1:
        raise ValueError("batch must contain tasks from exactly one region")
    stream_id = f"semantic-expansion-region-{next(iter(regions))}"
    if parent["status"] != "running":
        from scripts.storage.batch_terminal_verifier import inspect_batch_terminal_state
        events = _read_queue_events(repo, stream_id)
        verified = inspect_batch_terminal_state(
            db_path, batch_run_id, [row["task_id"] for row in rows], events,
            expected_outcomes={row["task_id"]: row["outcome"] for row in rows},
        )
        if verified.get("status") == "already_finalized_verified":
            return {"run_id": batch_run_id, "status": status, "counts": counts, "total": total}
        raise ValueError(
            "cannot repeat batch finalization without verified terminal journal state: "
            f"{verified.get('reason', verified.get('status'))}"
        )
    from scripts.storage.queue_journal_service import append_and_replay_queue_event
    append_and_replay_queue_event(
        db_path=db_path, repo=repo, stream_id=stream_id, event_id=event_id,
        event_type="batch_finalized", payload=payload,
        precondition={"outcome_fingerprint": fingerprint},
        apply_event=_apply_queue_event,
        transaction_guard=_verify_lineage_before_success_transition,
    )
    return {"run_id": batch_run_id, "status": status, "counts": counts, "total": total}

def batch_task_rows(db_path: str | Path, batch_run_id: str) -> list[dict]:
    """Return all selected tasks, including pending/failed rows without child runs."""
    ensure_batch_task_schema(db_path)
    with connect(db_path) as db:
        return [
            dict(row) for row in db.execute(
                """
                SELECT bt.batch_run_id, bt.task_id, bt.task_run_id, bt.outcome, bt.recorded_at,
                       bt.error_summary, pr.status AS task_run_status
                FROM semantic_expansion_batch_tasks bt
                LEFT JOIN pipeline_runs pr ON pr.run_id=bt.task_run_id
                WHERE bt.batch_run_id=?
                ORDER BY bt.task_id
                """,
                (batch_run_id,),
            ).fetchall()
        ]


def reconcile_pending_batch_links(
    db_path: str | Path, batch_run_id: str | None = None, *,
    repo: str = "Metallianoru/scripts",
) -> list[dict]:
    """Repair pending associations only through journaled success transitions.

    A deterministic child run must already be imported and succeeded. Each
    repair is appended to the regional queue journal before the SQLite state
    and batch association are changed.
    """
    ensure_batch_task_schema(db_path)
    with connect(db_path) as db:
        sql = """
            SELECT bt.batch_run_id, bt.task_id
            FROM semantic_expansion_batch_tasks bt
            JOIN semantic_expansion_tasks t ON t.task_id=bt.task_id
            JOIN pipeline_runs parent ON parent.run_id=bt.batch_run_id
            WHERE bt.outcome='pending'
              AND parent.stage='semantic_expansion_batch'
              AND parent.status='running'
              AND t.status IN ('pending','queued','failed','collected')
        """
        params: tuple = ()
        if batch_run_id is not None:
            sql += " AND bt.batch_run_id=?"
            params = (batch_run_id,)
        rows = db.execute(sql, params).fetchall()
        eligible = []
        for row in rows:
            task_run_id = task_collection_run_id(row["task_id"])
            child = db.execute(
                "SELECT stage, status FROM pipeline_runs WHERE run_id=?",
                (task_run_id,),
            ).fetchone()
            if child is not None and child["stage"] == "wordstat_collection" and child["status"] == "succeeded":
                eligible.append((row["batch_run_id"], row["task_id"]))

    repaired: list[dict] = []
    touched_batches: set[str] = set()
    for current_batch_id, task_id in eligible:
        task_run_id = record_batch_task_success(
            db_path, current_batch_id, task_id, "restored", repo=repo
        )
        repaired.append({
            "batch_run_id": current_batch_id,
            "task_id": task_id,
            "task_run_id": task_run_id,
            "outcome": "restored",
        })
        touched_batches.add(current_batch_id)
    # A success event may already have been replayed after a crash, leaving
    # every task association complete while the parent batch is still running.
    # Finalize such batches too; never finalize while any task remains pending.
    with connect(db_path) as db:
        sql = """
            SELECT parent.run_id
            FROM pipeline_runs parent
            WHERE parent.stage='semantic_expansion_batch'
              AND parent.status='running'
              AND EXISTS (
                  SELECT 1 FROM semantic_expansion_batch_tasks bt
                  WHERE bt.batch_run_id=parent.run_id
              )
              AND NOT EXISTS (
                  SELECT 1 FROM semantic_expansion_batch_tasks bt
                  WHERE bt.batch_run_id=parent.run_id AND bt.outcome='pending'
              )
        """
        params: tuple = ()
        if batch_run_id is not None:
            sql += " AND parent.run_id=?"
            params = (batch_run_id,)
        ready_to_finalize = [
            row["run_id"] for row in db.execute(sql, params).fetchall()
        ]
    for ready_batch_id in sorted(set(ready_to_finalize) | touched_batches):
        finalize_batch_run(db_path, ready_batch_id, repo=repo)
    return repaired
