"""Restore-first worker for a user-dispatched, multi-topic Wordstat collection."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path
import sys
from typing import Callable

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))

from common.config import DEFAULT_DB_PATH, DEFAULT_REGION_ID, DEFAULT_PHRASES_PER_TOPIC, canonical_region_id  # noqa: E402
from common.database import initialize_database  # noqa: E402
from common.rate_limit import restore_api_request_events  # noqa: E402
from scripts.storage.task_errors import TaskInfrastructureError  # noqa: E402
from scripts.storage.task_recovery import _validate_task_csv, task_collection_run_id  # noqa: E402
from scripts.storage.task_result_store import (  # noqa: E402
    mark_v2_task_attempt_started,
    record_v2_task_request_event,
    restore_task_request_events,
    restore_task_result,
    stage_v2_task_result,
    TaskAttemptInProgressError,
)


def default_task_id() -> str:
    run_id = os.environ.get("GITHUB_RUN_ID")
    if run_id:
        return f"WORDSTAT-{run_id}"
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"WORDSTAT-{stamp}"


def process_wordstat_collection(
    *,
    topics: list[str],
    region_id: str = DEFAULT_REGION_ID,
    phrases_per_topic: int = DEFAULT_PHRASES_PER_TOPIC,
    db_path: str | Path = DEFAULT_DB_PATH,
    repo: str = "Metallianoru/scripts",
    task_id: str | None = None,
    output_dir: str | Path | None = None,
    collector: Callable | None = None,
    importer: Callable | None = None,
    runner: Callable | None = None,
    partitioned_import: bool = False,
) -> dict:
    """Restore a prior result first; otherwise mark intent, collect, stage, restore, import."""
    if not topics or any(not str(topic).strip() for topic in topics):
        raise ValueError("at least one non-empty Wordstat topic is required")
    if not 1 <= phrases_per_topic <= 2000:
        raise ValueError("phrases_per_topic must be between 1 and 2000")
    if type(partitioned_import) is not bool:
        raise ValueError("partitioned_import must be a bool")
    stable_task_id = task_id or default_task_id()
    run_id = task_collection_run_id(stable_task_id)
    database = Path(db_path)
    initialize_database(database)
    output_root = Path(output_dir or (
        ROOT_DIR / "data" / "raw" / "wordstat" / "durable_collection"
    ))
    output_root.mkdir(parents=True, exist_ok=True)
    restore_dir = output_root / "restored"
    restore_dir.mkdir(parents=True, exist_ok=True)
    local_csv = output_root / f"{stable_task_id}.csv"

    def restore():
        try:
            try:
                if runner is None:
                    restored = restore_task_result(repo, stable_task_id, restore_dir)
                else:
                    restored = restore_task_result(repo, stable_task_id, restore_dir, runner=runner)
            except TaskAttemptInProgressError:
                events = restore_task_request_events(repo, stable_task_id, runner=runner)
                restore_api_request_events(events, database)
                raise
            events = restore_task_request_events(repo, stable_task_id, runner=runner)
            restore_api_request_events(events, database)
            return restored
        except Exception as exc:
            raise TaskInfrastructureError(
                f"could not recover Wordstat task {stable_task_id}: {exc}"
            ) from exc

    restored = restore()
    source = "restored"
    if restored is None:
        marker_written = False
        task_owner_token: str | None = None

        def before_request() -> None:
            nonlocal marker_written, task_owner_token
            if marker_written:
                return
            try:
                if runner is None:
                    intent = mark_v2_task_attempt_started(repo, stable_task_id, provenance={
                        "region_id": canonical_region_id(str(region_id)),
                        "collected_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                        "source_file": f"wordstat-task-{stable_task_id}.csv",
                    })
                else:
                    intent = mark_v2_task_attempt_started(repo, stable_task_id, runner=runner, provenance={
                        "region_id": canonical_region_id(str(region_id)),
                        "collected_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                        "source_file": f"wordstat-task-{stable_task_id}.csv",
                    })
                task_owner_token = intent.get("owner_token")
                if not isinstance(task_owner_token, str) or len(task_owner_token) != 32:
                    raise RuntimeError("durable task intent did not return its owner token")
                marker_written = True
            except Exception as exc:
                raise TaskInfrastructureError(
                    f"could not persist paid-attempt intent for {stable_task_id}: {exc}"
                ) from exc

        def on_request_reserved(request_id: str, requested_at: float) -> None:
            try:
                if not marker_written or not isinstance(task_owner_token, str):
                    raise RuntimeError("request reservation attempted without this worker owning the task intent")
                record_v2_task_request_event(
                    repo, stable_task_id, request_id, requested_at,
                    runner=runner, owner_token=task_owner_token,
                )
            except Exception as exc:
                raise TaskInfrastructureError(
                    f"could not persist request reservation for {stable_task_id}: {exc}"
                ) from exc

        try:
            active_collector = collector
            if active_collector is None:
                from scripts.collectors.wordstat_collector import collect as active_collector
            active_collector(
                topics, str(region_id), phrases_per_topic, local_csv, database,
                before_request=before_request,
                on_request_reserved=on_request_reserved,
            )
        except Exception as exc:
            if isinstance(exc, TaskInfrastructureError):
                raise
            raise TaskInfrastructureError(
                f"Wordstat collection failed for task {stable_task_id}: {exc}"
            ) from exc

        try:
            _validate_task_csv(local_csv)
        except ValueError as exc:
            raise TaskInfrastructureError(
                f"Wordstat CSV validation failed for task {stable_task_id}: {exc}"
            ) from exc

        try:
            if not marker_written or not isinstance(task_owner_token, str):
                raise RuntimeError("result staging attempted without this worker owning the task intent")
            if runner is None:
                stage_v2_task_result(repo, stable_task_id, local_csv, owner_token=task_owner_token)
            else:
                stage_v2_task_result(
                    repo, stable_task_id, local_csv, runner=runner,
                    owner_token=task_owner_token,
                )
        except Exception as exc:
            raise TaskInfrastructureError(
                f"could not durably stage Wordstat result {stable_task_id}: {exc}"
            ) from exc

        restored = restore()
        if restored is None:
            raise TaskInfrastructureError(
                f"staged Wordstat result {stable_task_id} cannot be restored"
            )
        source = "collected_and_staged"

    result_path = Path(restored)
    try:
        _validate_task_csv(result_path)
    except ValueError as exc:
        raise TaskInfrastructureError(
            f"restored Wordstat CSV validation failed for {stable_task_id}: {exc}"
        ) from exc

    try:
        if partitioned_import:
            from scripts.importers.partitioned_wordstat_backend import publish_partitioned_csv
            publish_partitioned_csv(
                result_path, run_id, database, str(region_id), repo,
                output_root / "partitions", output_root / "partition-remote-verify",
                runner=runner or subprocess.run,
            )
        else:
            active_importer = importer
            if active_importer is None:
                from scripts.importers.wordstat_importer import import_csv as active_importer
            active_importer(
                result_path, database, str(region_id), run_id,
                allow_empty=True, durable_task=True,
            )
    except Exception as exc:
        raise TaskInfrastructureError(
            f"could not import Wordstat task {stable_task_id}: {exc}"
        ) from exc

    return {
        "status": "succeeded",
        "task_id": stable_task_id,
        "run_id": run_id,
        "source": source,
        "topics": topics,
        "region_id": str(region_id),
        "phrases_per_topic": phrases_per_topic,
        "result_file": str(result_path),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Collect or restore a durable multi-topic Wordstat task."
    )
    parser.add_argument("--topics", help="Comma/newline-separated topics; empty uses saved defaults.")
    parser.add_argument("--region", default=DEFAULT_REGION_ID)
    parser.add_argument("--phrases-per-topic", type=int, default=DEFAULT_PHRASES_PER_TOPIC)
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH))
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", "Metallianoru/scripts"))
    parser.add_argument("--task-id", default=default_task_id())
    parser.add_argument("--output-dir")
    parser.add_argument(
        "--partitioned-import", action="store_true",
        help="Also publish and verify a per-run SQLite partition before marking import succeeded.",
    )
    args = parser.parse_args()

    from scripts.collectors.wordstat_collector import parse_topics

    topics = parse_topics(args.topics)
    result = process_wordstat_collection(
        topics=topics,
        region_id=args.region,
        phrases_per_topic=args.phrases_per_topic,
        db_path=args.db,
        repo=args.repo,
        task_id=args.task_id,
        output_dir=args.output_dir,
        partitioned_import=args.partitioned_import,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
