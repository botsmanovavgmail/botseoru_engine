"""Production crash-safe semantic expansion worker with task-level recovery.

The legacy collection CLI is disabled; production collection uses this durable
entry point and its journal-backed queue state transitions.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path
import sys

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))

from common.config import DEFAULT_DB_PATH, DEFAULT_REGION_ID, canonical_region_id  # noqa: E402
from common.database import connect, initialize_database  # noqa: E402
from scripts.storage.batch_orchestrator import process_task_batch  # noqa: E402
from scripts.storage.task_recovery import task_collection_run_id  # noqa: E402
from scripts.storage.wordstat_task_adapters import build_wordstat_task_callbacks  # noqa: E402
from scripts.storage.queue_journal_release_store import read_queue_events  # noqa: E402
from scripts.storage.lineage_recovery_guard import verify_successful_task_lineage  # noqa: E402


def _batch_run_id(task_ids: list[str], explicit: str | None = None) -> str:
    if explicit:
        return explicit
    run_id = os.environ.get("GITHUB_RUN_ID")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    if run_id:
        value = f"WORDSTAT-BATCH-{run_id}-{attempt}"
    else:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        digest = hashlib.sha256("|".join(task_ids).encode("utf-8")).hexdigest()[:10].upper()
        value = f"WORDSTAT-BATCH-{stamp}-{digest}"
    if len(value) > 120:
        raise ValueError("generated batch run ID exceeds supported length")
    return value


def _restore_journaled_success_results(
    db_path: Path,
    repo: str,
    region_id: str,
    output_root: Path,
    callbacks: dict,
    selected_tasks: list[dict],
) -> int:
    """Re-import durable child results before replaying queue success events."""
    stream_id = f"semantic-expansion-region-{region_id}"
    events = read_queue_events(repo, stream_id)
    successes: dict[str, str] = {}
    task_definitions: dict[str, dict] = {}
    batch_task_sets: dict[str, set[str]] = {}
    for event in events:
        if event["event_type"] in {"tasks_enqueued", "approved_tasks_enqueued"}:
            for task in event["payload"].get("tasks", []):
                if task.get("create_task", True) or task["task_id"] not in task_definitions:
                    task_definitions[task["task_id"]] = task
            continue
        if event["event_type"] == "batch_created":
            payload = event.get("payload")
            if not isinstance(payload, dict):
                raise RuntimeError("queue journal batch-created event has an invalid payload")
            batch_id = payload.get("batch_run_id")
            task_ids = payload.get("task_ids")
            if (not isinstance(batch_id, str) or not batch_id
                    or not isinstance(task_ids, list) or not task_ids
                    or any(not isinstance(task_id, str) or not task_id for task_id in task_ids)
                    or len(task_ids) != len(set(task_ids))):
                raise RuntimeError("queue journal batch-created event has invalid task identities")
            if batch_id in batch_task_sets:
                raise RuntimeError(f"queue journal contains duplicate batch creation: {batch_id}")
            batch_task_sets[batch_id] = set(task_ids)
            continue
        if event["event_type"] != "task_outcome_recorded":
            continue
        payload = event.get("payload")
        if not isinstance(payload, dict):
            raise RuntimeError("queue journal task-outcome event has an invalid payload")
        if payload.get("outcome") in {"restored", "collected"}:
            task_id = payload.get("task_id")
            batch_id = payload.get("batch_run_id")
            child_run_id = payload.get("task_run_id")
            if (not isinstance(batch_id, str) or batch_id not in batch_task_sets
                    or not isinstance(task_id, str)
                    or task_id not in batch_task_sets[batch_id]):
                raise RuntimeError(
                    "queue journal successful outcome is not bound to a preceding batch-created event"
                )
            if child_run_id != task_collection_run_id(task_id):
                raise RuntimeError(f"queue journal has a non-deterministic child run ID for {task_id}")
            successes[task_id] = child_run_id
    with connect(db_path) as db:
        recovery_rows = [
            dict(row) for row in db.execute(
                "SELECT t.task_id, t.keyword_id, k.display_query, t.priority "
                "FROM semantic_expansion_tasks t JOIN keywords k ON k.keyword_id=t.keyword_id "
                f"WHERE t.task_id IN ({','.join('?' for _ in successes)})",
                list(successes),
            ).fetchall()
        ] if successes else []
        present_ids = {row["task_id"] for row in recovery_rows}
        for task_id in sorted(set(successes) - present_ids):
            definition = task_definitions.get(task_id)
            if definition is None:
                raise RuntimeError(f"queue journal references task {task_id} without a durable enqueue event")
            keyword = db.execute(
                "SELECT display_query FROM keywords WHERE keyword_id=?",
                (definition["keyword_id"],),
            ).fetchone()
            if keyword is None:
                keyword_definition = next(
                    (item for event in events
                     if event["event_type"] in {"tasks_enqueued", "approved_tasks_enqueued"}
                     for item in event["payload"].get("keywords", [])
                     if item["keyword_id"] == definition["keyword_id"]),
                    None,
                )
                if keyword_definition is None:
                    raise RuntimeError(f"queue journal task {task_id} references a missing keyword")
                display_query = keyword_definition["display_query"]
            else:
                display_query = keyword["display_query"]
            recovery_rows.append({
                "task_id": task_id,
                "keyword_id": definition["keyword_id"],
                "display_query": display_query,
                "priority": (
                    definition.get("priority")
                    if definition.get("priority") is not None
                    else definition.get("task_snapshot", {}).get("priority", 0)
                ),
            })
    recovered_ids = {row["task_id"] for row in recovery_rows}
    if recovered_ids != set(successes):
        raise RuntimeError("queue journal task recovery definitions are incomplete")
    combined = {str(task["task_id"]): task for task in selected_tasks}
    combined.update({str(task["task_id"]): task for task in recovery_rows})
    callbacks["bind_tasks"](list(combined.values()))
    restored = 0
    for task_id, child_run_id in successes.items():
        # Never trust a succeeded status alone: a rolled-back or incomplete
        # registry snapshot may retain the run row while losing observations.
        # Restore the immutable CSV and pass it through the importer's exact
        # succeeded-run parity check before replaying the success event.
        destination = output_root / "journal-recovery" / task_id
        result_path = callbacks["restore_result"](task_id, destination)
        if result_path is None:
            raise RuntimeError(
                f"queue journal records successful task {task_id}, but its durable task result is unavailable"
            )
        callbacks["import_result"](child_run_id, result_path)
        with connect(db_path) as db:
            child = db.execute(
                "SELECT stage, status FROM pipeline_runs WHERE run_id=?", (child_run_id,)
            ).fetchone()
        if child is None or child["stage"] != "wordstat_collection" or child["status"] != "succeeded":
            raise RuntimeError(
                f"durable task result for {task_id} did not restore a succeeded child run"
            )
        restored += 1
    return restored



_WORKFLOW_BATCH_ID = re.compile(r"^WORDSTAT-BATCH-(\d+)-(\d+)$")


def _finalize_completed_workflow_batches(
    db_path: str | Path,
    repo: str,
    region_id: str,
    runner=None,
) -> list[str]:
    """Release claims only when GitHub confirms the owning workflow attempt ended.

    Timestamp-based/manual batch IDs are deliberately not reclaimed: without
    an authoritative owner identity, guessing that a writer is dead is unsafe.
    """
    command_runner = runner or subprocess.run
    with connect(db_path) as db:
        rows = db.execute(
            """
            SELECT DISTINCT parent.run_id
            FROM pipeline_runs parent
            JOIN semantic_expansion_batch_tasks bt ON bt.batch_run_id=parent.run_id
            JOIN semantic_expansion_tasks task ON task.task_id=bt.task_id
            WHERE parent.stage='semantic_expansion_batch'
              AND parent.status='running'
              AND task.region_id=?
            ORDER BY parent.run_id
            """,
            (str(region_id),),
        ).fetchall()

    finalized: list[str] = []
    from scripts.storage.task_run_catalog import finalize_batch_run

    for row in rows:
        batch_id = row["run_id"]
        match = _WORKFLOW_BATCH_ID.fullmatch(batch_id)
        if match is None:
            continue
        workflow_id, attempt = int(match.group(1)), int(match.group(2))
        if workflow_id < 1 or attempt < 1:
            continue
        completed = command_runner(
            ["gh", "api", f"repos/{repo}/actions/runs/{workflow_id}"],
            check=True, capture_output=True, text=True,
        )
        try:
            metadata = json.loads(completed.stdout)
        except (TypeError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                f"GitHub returned invalid workflow metadata for batch {batch_id}"
            ) from exc
        if not isinstance(metadata, dict):
            raise RuntimeError(f"GitHub returned invalid workflow metadata for batch {batch_id}")
        current_attempt = metadata.get("run_attempt")
        if (type(metadata.get("id")) is not int or metadata["id"] != workflow_id
                or type(current_attempt) is not int or current_attempt < attempt):
            continue
        # A newer GitHub attempt can exist only after the previous attempt has
        # completed. Otherwise require the exact owning attempt to be completed.
        if current_attempt == attempt and (
            metadata.get("status") != "completed"
            or not isinstance(metadata.get("conclusion"), str)
            or not metadata["conclusion"]
        ):
            continue
        # Finalization preserves pending task outcomes; it releases only this
        # completed attempt's claim. A later batch still performs restore-first.
        finalize_batch_run(db_path, batch_id, repo=repo)
        finalized.append(batch_id)
    return finalized


def process_pending_tasks_durable(
    db_path: str | Path = DEFAULT_DB_PATH,
    repo: str = "Metallianoru/scripts",
    region_id: str = DEFAULT_REGION_ID,
    source_run_id: str | None = None,
    max_tasks: int = 30,
    phrases_per_topic: int = 2000,
    output_dir: str | Path | None = None,
    batch_run_id: str | None = None,
    callbacks_factory=build_wordstat_task_callbacks,
    partitioned_import: bool = False,
) -> dict:
    """Select a bounded retryable batch and process it restore-first, task by task."""
    region_id = canonical_region_id(region_id)
    if max_tasks < 1:
        raise ValueError("max_tasks must be at least 1")
    if not 1 <= phrases_per_topic <= 2000:
        raise ValueError("phrases_per_topic must be between 1 and 2000")
    if type(partitioned_import) is not bool:
        raise ValueError("partitioned_import must be a bool")
    if partitioned_import and callbacks_factory is not build_wordstat_task_callbacks:
        raise ValueError("partitioned import requires the production durable task adapter")

    database = Path(db_path)
    initialize_database(database)
    output_root = Path(output_dir or (
        ROOT_DIR / "data" / "raw" / "wordstat" / "semantic_expansion" / "task_results"
    ))
    output_root.mkdir(parents=True, exist_ok=True)

    # Do not rewrite stale queued statuses outside the journal. Rehydrate
    # durable queue events before deciding that the queue is empty: the registry
    # snapshot may predate a committed enqueue event.
    callbacks = callbacks_factory(
        repo=repo,
        db_path=database,
        region_id=str(region_id),
        phrases_per_topic=phrases_per_topic,
        output_dir=output_root,
        **({
            "partitioned_import": True,
            "partition_dir": output_root / "partitions",
            "remote_verify_dir": output_root / "partition-remote-verify",
        } if partitioned_import else {}),
    )

    with connect(database) as db:
        initial_preflight = [
            dict(row) for row in db.execute(
                """SELECT t.task_id FROM semantic_expansion_tasks t
                   WHERE t.status IN ('pending','queued','failed','collected')
                   ORDER BY t.task_id"""
            ).fetchall()
        ]
        initial_tasks = [
            dict(row) for row in db.execute(
                """SELECT t.task_id, t.keyword_id, k.display_query, t.priority
                   FROM semantic_expansion_tasks t
                   JOIN keywords k ON k.keyword_id=t.keyword_id
                   WHERE t.status IN ('pending','queued','failed') AND t.region_id=?
                   ORDER BY t.priority DESC, t.created_at, t.task_id LIMIT ?""",
                (str(region_id), max_tasks),
            ).fetchall()
        ]

    callbacks["bind_tasks"](initial_tasks)
    # Restore the global API limiter history for every task currently known.
    callbacks["preflight_restore"](initial_preflight)

    # Durable child results must be available before success events are replayed.
    # Task binding definitions can come from the enqueue journal if the registry
    # snapshot predates the corresponding task rows.
    _restore_journaled_success_results(
        database, repo, str(region_id), output_root, callbacks, initial_tasks,
    )

    from scripts.storage.queue_journal_cursor_store import replay_queue_events
    from scripts.storage.task_run_catalog import (
        _apply_queue_event, _verify_lineage_before_success_transition,
        ensure_batch_task_schema,
    )

    ensure_batch_task_schema(database)
    stream_id = f"semantic-expansion-region-{region_id}"
    durable_events = read_queue_events(repo, stream_id)
    replay_queue_events(
        database, stream_id, durable_events, _apply_queue_event,
        transaction_guard=_verify_lineage_before_success_transition,
    )

    # A registry rollback can retain an advanced queue cursor while losing
    # lineage rows. Reconcile successful tasks against the complete enqueue journal.
    verify_successful_task_lineage(database, durable_events)

    # A crash can leave an imported child run linked to a still-pending parent
    # association. Repair every eligible running batch before selecting new work.
    from scripts.storage.task_run_catalog import reconcile_pending_batch_links
    reconcile_pending_batch_links(database, repo=repo)

    # A batch with no imported child result may remain pending after its runner
    # dies. Release only claims whose exact GitHub workflow attempt is completed.
    _finalize_completed_workflow_batches(database, repo, str(region_id))

    # Replay may have reconstructed tasks missing from the restored snapshot.
    # Re-query and restore their request histories before any new paid request.
    with connect(database) as db:
        preflight_tasks = [
            dict(row) for row in db.execute(
                """SELECT t.task_id FROM semantic_expansion_tasks t
                   WHERE t.status IN ('pending','queued','failed','collected')
                   ORDER BY t.task_id"""
            ).fetchall()
        ]
        sql = """
            SELECT t.task_id, t.keyword_id, k.display_query, t.priority
            FROM semantic_expansion_tasks t
            JOIN keywords k ON k.keyword_id=t.keyword_id
            WHERE t.status IN ('pending','queued','failed') AND t.region_id=?
        """
        params: list[object] = [str(region_id)]
        if source_run_id:
            sql += (
                " AND (t.source_collection_run_id=? OR EXISTS ("
                "SELECT 1 FROM semantic_expansion_lineage lineage "
                "WHERE lineage.task_id=t.task_id AND lineage.source_run_id=?))"
            )
            params.extend((source_run_id, source_run_id))
        sql += " ORDER BY t.priority DESC, t.created_at, t.task_id LIMIT ?"
        params.append(max_tasks)
        tasks = [dict(row) for row in db.execute(sql, params).fetchall()]

    callbacks["bind_tasks"](tasks)
    callbacks["preflight_restore"](preflight_tasks)

    if not tasks:
        return {
            "status": "empty", "selected": 0, "collected": 0, "restored": 0,
            "failed": 0, "paused": False, "pending_after_run": 0,
            "batch_run_id": None, "items": [],
        }

    parent_run_id = _batch_run_id([str(task["task_id"]) for task in tasks], batch_run_id)

    result = process_task_batch(
        database,
        parent_run_id,
        tasks,
        output_root,
        restore_result=callbacks["restore_result"],
        collect_result=callbacks["collect_result"],
        stage_result=callbacks["stage_result"],
        import_result=callbacks["import_result"],
        repo=repo,
    )

    with connect(database) as db:
        pending_query = (
            "SELECT COUNT(*) FROM semantic_expansion_tasks "
            "WHERE status IN ('pending','queued','failed') AND region_id=?"
        )
        pending_params: list[object] = [str(region_id)]
        if source_run_id:
            pending_query += (
                " AND (source_collection_run_id=? OR EXISTS ("
                "SELECT 1 FROM semantic_expansion_lineage lineage "
                "WHERE lineage.task_id=semantic_expansion_tasks.task_id "
                "AND lineage.source_run_id=?))"
            )
            pending_params.extend((source_run_id, source_run_id))
        pending = db.execute(pending_query, pending_params).fetchone()[0]

    counts = result.get("counts", {})
    output = {
        **result,
        "batch_run_id": parent_run_id,
        "selected": result.get("total", len(tasks)),
        "collected": counts.get("collected", 0),
        "restored": counts.get("restored", 0),
        "failed": counts.get("failed", 0),
        "pending_after_run": pending,
    }
    output["status"] = "partial" if result.get("status") != "succeeded" else "succeeded"
    return output


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Restore-first semantic expansion worker with durable task results."
    )
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH))
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", "Metallianoru/scripts"))
    parser.add_argument("--region", default=DEFAULT_REGION_ID)
    parser.add_argument("--source-run-id")
    parser.add_argument("--max-tasks", type=int, default=30)
    parser.add_argument("--phrases-per-topic", type=int, default=2000)
    parser.add_argument("--output-dir")
    parser.add_argument("--batch-run-id")
    parser.add_argument(
        "--partitioned-import", action="store_true",
        help="Also publish and verify a per-task SQLite partition before marking imports succeeded.",
    )
    args = parser.parse_args()
    result = process_pending_tasks_durable(
        db_path=args.db,
        repo=args.repo,
        region_id=args.region,
        source_run_id=args.source_run_id,
        max_tasks=args.max_tasks,
        phrases_per_topic=args.phrases_per_topic,
        output_dir=args.output_dir,
        batch_run_id=args.batch_run_id,
        partitioned_import=args.partitioned_import,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if result["status"] == "empty":
        raise SystemExit("No pending semantic-expansion tasks found.")
    if result["status"] == "partial":
        raise SystemExit("Durable semantic-expansion batch paused or partially failed; inspect task state.")


if __name__ == "__main__":
    main()
