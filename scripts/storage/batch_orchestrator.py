"""Per-task batch orchestration for the durable semantic expansion worker.

This module composes durable task recovery with the parent/child run catalog.
The production semantic-expansion collection workflow invokes this orchestrator
through ``semantic_expansion_durable_worker``.
"""
from __future__ import annotations

from pathlib import Path
from typing import Callable

from scripts.storage.task_recovery import recover_or_collect_task, _validate_task_result
from scripts.storage.task_errors import TaskInfrastructureError
from scripts.storage.task_run_catalog import (
    create_batch_run,
    finalize_batch_run,
    record_batch_task_failure,
    record_batch_task_success,
    update_batch_task_outcome,
)


class BatchCatalogError(RuntimeError):
    """Registry update failed after import; leave the task recoverable."""


def process_task_batch(
    db_path: str | Path,
    batch_run_id: str,
    tasks: list[dict],
    output_dir: str | Path,
    *,
    restore_result: Callable,
    collect_result: Callable,
    stage_result: Callable,
    import_result: Callable,
    pause_on_error: Callable[[Exception], bool] | None = None,
    preflight_restore: Callable[[list[dict]], object] | None = None,
    repo: str = "Metallianoru/scripts",
) -> dict:
    """Process selected tasks independently and persist every outcome.

    A pause error leaves the current and remaining tasks pending; ordinary
    per-task failures are recorded and do not discard successful tasks.
    Callbacks are injected so the state machine can be tested without GitHub
    Releases, Yandex credentials, or live Wordstat requests.
    """
    if not tasks:
        raise ValueError("batch must contain at least one task")
    task_ids = [str(task["task_id"]) for task in tasks]
    # Restore every selected task's durable API reservations before the first
    # task can make a new paid request. Per-task restore remains in place for
    # result recovery and idempotent ledger verification.
    if preflight_restore is not None:
        preflight_restore(tasks)
    create_batch_run(db_path, batch_run_id, task_ids, repo=repo)
    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)
    items: list[dict] = []
    paused = False

    for index, task in enumerate(tasks):
        task_id = str(task["task_id"])
        source_state = {"initial_restore_checked": False, "restored": False}

        def checked_restore(current_task_id, destination):
            try:
                restored = restore_result(current_task_id, destination)
            except Exception as exc:
                raise TaskInfrastructureError(
                    f"durable result lookup failed for {current_task_id}: {exc}"
                ) from exc
            # Recovery verifies a newly staged upload by restoring it again.
            # Only the first lookup determines whether this batch reused a
            # previously durable result or collected a fresh one.
            if not source_state["initial_restore_checked"]:
                source_state["initial_restore_checked"] = True
                source_state["restored"] = restored is not None
            return restored

        def checked_stage(current_task_id, result_path):
            try:
                return stage_result(current_task_id, result_path)
            except Exception as exc:
                raise TaskInfrastructureError(
                    f"durable result staging failed for {current_task_id}: {exc}"
                ) from exc

        def checked_import(run_id, result_path):
            try:
                return import_result(run_id, result_path)
            except Exception as exc:
                raise TaskInfrastructureError(
                    f"task import failed for {task_id}: {exc}"
                ) from exc

        def mark_imported(current_task_id):
            outcome = "restored" if source_state["restored"] else "collected"
            try:
                # The child import and both registry state changes are committed
                # together; a crash cannot leave the queue and batch ledger split.
                record_batch_task_success(
                    db_path, batch_run_id, current_task_id, outcome, repo=repo
                )
            except Exception as exc:
                raise BatchCatalogError(str(exc)) from exc

        try:
            result = recover_or_collect_task(
                task_id,
                root / task_id,
                restore_result=checked_restore,
                collect_result=collect_result,
                stage_result=checked_stage,
                import_result=checked_import,
                mark_collected=mark_imported,
            )
            outcome = "restored" if result["source"] == "restored" else "collected"
            items.append({**result, "outcome": outcome})
        except BatchCatalogError:
            # Do not relabel an already-imported task as failed. Leave the
            # parent row pending so the next attempt can retry idempotently.
            raise
        except TaskInfrastructureError as exc:
            # Storage/import failures are not task-level failures. Stop before
            # any later task can trigger another paid Wordstat request.
            update_batch_task_outcome(db_path, batch_run_id, task_id, "pending", repo=repo)
            items.append({
                "task_id": task_id, "status": "pending", "error": str(exc),
            })
            paused = True
            break
        except Exception as exc:
            if pause_on_error is not None and pause_on_error(exc):
                update_batch_task_outcome(db_path, batch_run_id, task_id, "pending", repo=repo)
                items.append({
                    "task_id": task_id, "status": "pending", "error": str(exc),
                })
                paused = True
                break
            record_batch_task_failure(db_path, batch_run_id, task_id, str(exc), repo=repo)
            items.append({
                "task_id": task_id, "status": "failed", "error": str(exc),
            })

    if paused:
        # Unvisited rows were inserted as pending when the parent batch began.
        pass
    summary = finalize_batch_run(db_path, batch_run_id, repo=repo)
    return {
        **summary,
        "items": items,
        "paused": paused,
        "unvisited": task_ids[len(items):] if paused else [],
    }



def prepare_partitioned_task_batch_results(
    db_path: str | Path,
    batch_run_id: str,
    tasks: list[dict],
    output_dir: str | Path,
    *,
    restore_result: Callable,
    collect_result: Callable,
    stage_result: Callable,
    preflight_restore: Callable[[list[dict]], object],
    repo: str = "Metallianoru/scripts",
) -> dict:
    """Restore/collect and durably stage every task before a separate batch import.

    This phase intentionally does not import partitions or mark task success.
    The caller must pass the returned task IDs to the partition-first batch
    lifecycle, verify its published registry snapshot, restore that snapshot
    into the worker registry, and only then journal task success transitions.
    """
    if not isinstance(tasks, list) or not tasks:
        raise ValueError("batch must contain at least one task")
    task_ids = [str(task["task_id"]) for task in tasks]
    if any(not task_id for task_id in task_ids) or len(task_ids) != len(set(task_ids)):
        raise ValueError("batch task IDs must be non-empty and unique")

    # Request history is restored for the whole selected set before any task
    # can make a paid request.
    preflight_restore(tasks)
    create_batch_run(db_path, batch_run_id, task_ids, repo=repo)
    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)

    prepared: list[dict] = []
    for task in tasks:
        task_id = str(task["task_id"])
        destination = root / task_id / "restored"
        destination.mkdir(parents=True, exist_ok=True)
        local_path = root / task_id / f"{task_id}.csv"
        try:
            restored = restore_result(task_id, destination)
            source = "restored"
            if restored is None:
                collected = collect_result(task_id, local_path)
                result_path = Path(collected) if collected is not None else local_path
                if not result_path.is_file() or result_path.is_symlink() or result_path.stat().st_size == 0:
                    raise TaskInfrastructureError(
                        f"collector produced no safe non-empty result for {task_id}"
                    )
                _validate_task_result(result_path, task_id)
                stage_result(task_id, result_path)
                # A stage response is not enough: prove independent restoration.
                restored = restore_result(task_id, destination)
                if restored is None:
                    raise TaskInfrastructureError(
                        f"staged result is not independently restorable for {task_id}"
                    )
                source = "collected_and_staged"

            result_path = Path(restored)
            if result_path.is_symlink() or not result_path.is_file() or result_path.stat().st_size == 0:
                raise TaskInfrastructureError(
                    f"restored durable result is missing or unsafe for {task_id}"
                )
            _validate_task_result(result_path, task_id)
            prepared.append({
                "task_id": task_id,
                "source": source,
                "result_file": str(result_path),
                "status": "durably_staged",
            })
        except Exception as exc:
            try:
                update_batch_task_outcome(db_path, batch_run_id, task_id, "pending", repo=repo)
            except Exception as catalog_exc:
                raise BatchCatalogError(
                    f"could not preserve pending state for {task_id}: {catalog_exc}"
                ) from catalog_exc
            return {
                "status": "paused",
                "batch_run_id": batch_run_id,
                "prepared_task_ids": [item["task_id"] for item in prepared],
                "items": prepared + [{
                    "task_id": task_id,
                    "status": "pending",
                    "error": str(exc),
                }],
                "unvisited": task_ids[len(prepared) + 1:],
                "recollection_authorized": False,
                "import_completed": False,
            }

    return {
        "status": "ready_for_partition_import",
        "batch_run_id": batch_run_id,
        "prepared_task_ids": [item["task_id"] for item in prepared],
        "items": prepared,
        "unvisited": [],
        "recollection_authorized": False,
        "import_completed": False,
    }



def activate_and_finalize_partitioned_task_batch(
    db_path: str | Path,
    batch_run_id: str,
    preparation: dict,
    batch_import: dict,
    *,
    repo: str,
    active_database: str | Path,
    active_partition_dir: str | Path,
    runner: Callable,
) -> dict:
    """Activate the verified child snapshot, then journal task and batch success."""
    from scripts.storage.partitioned_runtime_lifecycle import (
        activate_published_batch_snapshot,
    )

    if not isinstance(preparation, dict) or preparation.get("status") != "ready_for_partition_import":
        raise ValueError("batch preparation is not ready for partition import")
    if not isinstance(batch_import, dict) or batch_import.get("status") != "published_and_readback_verified":
        raise ValueError("batch import snapshot has not passed independent readback")
    prepared_ids = preparation.get("prepared_task_ids")
    items = preparation.get("items")
    if (
        not isinstance(prepared_ids, list) or not prepared_ids
        or not isinstance(items, list) or len(items) != len(prepared_ids)
        or [item.get("task_id") for item in items] != prepared_ids
    ):
        raise ValueError("prepared batch task manifest is incomplete or inconsistent")
    if batch_import.get("batch_run_id") != batch_run_id:
        raise ValueError("published snapshot does not identify this exact batch run")
    snapshot_id = batch_import.get("snapshot_id")
    if not isinstance(snapshot_id, str) or not snapshot_id:
        raise ValueError("batch import has no verified snapshot ID")
    if Path(db_path).resolve(strict=True) != Path(active_database).resolve(strict=True):
        raise ValueError(
            "batch journal database must be the same active registry restored from the child snapshot"
        )

    activation = activate_published_batch_snapshot(
        repo=repo,
        snapshot_id=snapshot_id,
        database=active_database,
        partition_dir=active_partition_dir,
        task_ids=prepared_ids,
        batch_run_id=batch_run_id,
        runner=runner,
    )
    if activation.get("status") != "active_runtime_verified":
        raise RuntimeError("active registry/partition handoff did not verify")

    # A retry may restore a child snapshot whose batch was already finalized
    # before the previous worker stopped. The activation layer independently
    # verifies that terminal journal state; do not append duplicate outcomes.
    if activation.get("already_finalized_verified") is True:
        finalized = finalize_batch_run(db_path, batch_run_id, repo=repo)
        if finalized.get("status") != "succeeded":
            raise RuntimeError(
                "previously finalized batch is verified but is not succeeded"
            )
        return {
            "status": "succeeded",
            "snapshot_id": snapshot_id,
            "activation": activation,
            "task_outcomes": [],
            "batch": finalized,
            "idempotent_terminal_retry": True,
        }

    if activation.get("task_success_journaling_authorized") is not True:
        raise RuntimeError("active snapshot does not authorize new task success events")

    outcomes = []
    for item in items:
        task_id = item["task_id"]
        source = item.get("source")
        if source == "restored":
            outcome = "restored"
        elif source == "collected_and_staged":
            outcome = "collected"
        else:
            raise ValueError(f"unsupported prepared task source for {task_id}")
        task_run_id = record_batch_task_success(
            db_path, batch_run_id, task_id, outcome, repo=repo,
        )
        outcomes.append({
            "task_id": task_id,
            "task_run_id": task_run_id,
            "outcome": outcome,
        })

    finalized = finalize_batch_run(db_path, batch_run_id, repo=repo)
    if finalized.get("status") != "succeeded":
        raise RuntimeError(
            "active snapshot is verified but batch finalization is not succeeded"
        )
    return {
        "status": "succeeded",
        "snapshot_id": snapshot_id,
        "activation": activation,
        "task_outcomes": outcomes,
        "batch": finalized,
    }
