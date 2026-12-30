"""Adapters connecting the tested task state machine to real Wordstat services.

All external failures are conservatively fail-closed. Until API failures have
reliable typed classification, even a phrase-specific collector error pauses
the batch rather than risking duplicate paid requests.
"""
from __future__ import annotations

from pathlib import Path
from datetime import datetime, timezone
import subprocess

from common.config import canonical_region_id
from typing import Callable

from common.rate_limit import restore_api_request_events

from scripts.storage.task_errors import TaskInfrastructureError
from scripts.storage.task_recovery import task_collection_run_id
from scripts.storage.task_result_store import (
    mark_v2_task_attempt_started,
    record_v2_task_request_event,
    restore_task_request_events,
    restore_task_result,
    stage_v2_task_result,
    TaskAttemptInProgressError,
)


def build_wordstat_task_callbacks(
    *,
    repo: str,
    db_path: str | Path,
    region_id: str,
    phrases_per_topic: int,
    output_dir: str | Path,
    collector: Callable | None = None,
    importer: Callable | None = None,
    runner: Callable | None = None,
    mark_attempt_started: Callable | None = None,
    record_request_event: Callable | None = None,
    partitioned_import: bool = False,
    partition_dir: str | Path | None = None,
    remote_verify_dir: str | Path | None = None,
) -> dict[str, Callable]:
    """Return callbacks for process_task_batch without changing API limits.

    The collector receives the existing shared SQLite path, preserving its
    request limiter and counters. Each task writes to a stable task-specific
    local filename; durable storage is keyed by task ID, not that filename.
    """
    if type(partitioned_import) is not bool:
        raise ValueError("partitioned_import must be a bool")
    if partitioned_import and (partition_dir is None or remote_verify_dir is None):
        raise ValueError("partitioned import requires partition_dir and remote_verify_dir")
    if partitioned_import and mark_attempt_started is not None:
        raise ValueError(
            "partitioned import requires the built-in provenance-aware paid-attempt marker"
        )
    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)
    database = Path(db_path)

    def preflight_restore(tasks: list[dict]) -> int:
        """Restore all supplied task ledgers before any new collection request."""
        try:
            all_events = []
            seen_task_ids = set()
            for task in tasks:
                task_id = str(task["task_id"])
                if task_id in seen_task_ids:
                    raise ValueError(f"duplicate task_id in preflight: {task_id}")
                seen_task_ids.add(task_id)
                all_events.extend(
                    restore_task_request_events(repo, task_id, runner=runner)
                )
            return restore_api_request_events(all_events, database)
        except Exception as exc:
            raise TaskInfrastructureError(
                f"could not preflight durable API request history: {exc}"
            ) from exc

    def restore_result(task_id: str, destination: str | Path):
        try:
            try:
                if runner is None:
                    restored = restore_task_result(repo, task_id, destination)
                else:
                    restored = restore_task_result(repo, task_id, destination, runner=runner)
            except TaskAttemptInProgressError:
                events = restore_task_request_events(repo, task_id, runner=runner)
                restore_api_request_events(events, database)
                raise
            events = restore_task_request_events(repo, task_id, runner=runner)
            restore_api_request_events(events, database)
            return restored
        except Exception as exc:
            raise TaskInfrastructureError(
                f"could not restore durable result for {task_id}: {exc}"
            ) from exc

    def collect_result(task_id: str, destination: str | Path):
        target = Path(destination)
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            task_provenance = {
                    "region_id": canonical_region_id(str(region_id)),
                    "collected_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "source_file": f"wordstat-task-{task_id}.csv",
                }
            if mark_attempt_started is not None:
                marker = lambda current_task_id: mark_attempt_started(current_task_id)
            else:
                marker = lambda current_task_id: mark_v2_task_attempt_started(
                    repo, current_task_id, runner=runner,
                    provenance=task_provenance,
                )
            intent_marked = False
            task_owner_token: str | None = None

            def before_request() -> None:
                nonlocal intent_marked, task_owner_token
                if not intent_marked:
                    intent = marker(task_id)
                    if isinstance(intent, dict):
                        task_owner_token = intent.get("owner_token")
                    intent_marked = True

            recorder = record_request_event or (
                lambda request_id, requested_at: record_v2_task_request_event(
                    repo, task_id, request_id, requested_at, runner=runner,
                    owner_token=task_owner_token,
                )
            )

            def on_request_reserved(request_id: str, requested_at: float) -> None:
                try:
                    recorder(request_id, requested_at)
                except Exception as exc:
                    raise TaskInfrastructureError(
                        f"could not persist API request reservation for {task_id}: {exc}"
                    ) from exc

            active_collector = collector
            if active_collector is None:
                from scripts.collectors.wordstat_collector import collect as active_collector
            active_collector(
                [str(task_id_phrase[task_id])], str(region_id),
                phrases_per_topic, target, database,
                before_request=before_request,
                on_request_reserved=on_request_reserved,
            )
        except Exception as exc:
            raise TaskInfrastructureError(
                f"Wordstat collector stopped for {task_id}: {exc}"
            ) from exc
        if not target.is_file() or target.stat().st_size == 0:
            raise TaskInfrastructureError(
                f"Wordstat collector produced no CSV for {task_id}"
            )
        return target

    # Filled by the worker immediately before processing the selected batch.
    task_id_phrase: dict[str, str] = {}

    def bind_tasks(tasks: list[dict]) -> None:
        task_id_phrase.clear()
        for task in tasks:
            task_id = str(task["task_id"])
            phrase = str(task["display_query"]).strip()
            if not task_id or not phrase:
                raise ValueError("each task requires a task_id and display_query")
            if task_id in task_id_phrase:
                raise ValueError(f"duplicate task_id in batch: {task_id}")
            task_id_phrase[task_id] = phrase

    def stage_result(task_id: str, source: str | Path):
        try:
            if runner is None:
                staged = stage_v2_task_result(repo, task_id, source)
            else:
                staged = stage_v2_task_result(repo, task_id, source, runner=runner)
            if partitioned_import and not isinstance(staged.get("provenance"), dict):
                raise RuntimeError(
                    "partition-first import requires schema-v3 durable task provenance; "
                    "legacy task intents need manual reconciliation"
                )
            return staged
        except Exception as exc:
            raise TaskInfrastructureError(
                f"could not durably stage result for {task_id}: {exc}"
            ) from exc

    def import_result(run_id: str, source: str | Path):
        try:
            expected = task_collection_run_id(next(
                task_id for task_id in task_id_phrase
                if task_collection_run_id(task_id) == run_id
            ))
            if expected != run_id:
                raise ValueError("unstable task collection run ID")
            if partitioned_import:
                from scripts.importers.partitioned_wordstat_backend import publish_partitioned_csv
                return publish_partitioned_csv(
                    Path(source), run_id, database, str(region_id), repo,
                    partition_dir, remote_verify_dir,
                    runner=runner or subprocess.run,
                )
            active_importer = importer
            if active_importer is None:
                from scripts.importers.wordstat_importer import import_csv as active_importer
            return active_importer(
                Path(source), database, str(region_id), run_id,
                allow_empty=True, durable_task=True,
            )
        except Exception as exc:
            raise TaskInfrastructureError(
                f"could not import task run {run_id}: {exc}"
            ) from exc

    return {
        "bind_tasks": bind_tasks,
        "preflight_restore": preflight_restore,
        "restore_result": restore_result,
        "collect_result": collect_result,
        "stage_result": stage_result,
        "import_result": import_result,
    }
