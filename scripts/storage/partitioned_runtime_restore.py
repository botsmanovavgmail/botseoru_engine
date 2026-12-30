"""One-shot bootstrap for a verified partition-backed Wordstat runtime.

This command restores the registry first, then restores exactly the partition
corpus named by that verified snapshot. It deliberately refuses bootstrap and
legacy/unbound snapshots; callers must not start partition-backed consumers
unless this command succeeds.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path
from typing import Callable
import subprocess

from scripts.storage.partition_corpus_restore import restore_partition_corpus
from scripts.storage.registry_snapshot_store import restore_latest_registry


def restore_partitioned_runtime(
    repo: str,
    database: str | Path,
    partition_dir: str | Path,
    runner: Callable = subprocess.run,
    *,
    allowed_orphan: dict | None = None,
    allowed_orphans: list[dict] | tuple[dict, ...] | None = None,
) -> dict:
    """Restore a verified corpus, optionally proving task-bound orphan(s)."""
    database_path = Path(database)
    snapshot = restore_latest_registry(repo, database_path, runner=runner)
    if snapshot is None:
        raise RuntimeError(
            "partition-backed runtime cannot start from an unversioned bootstrap database"
        )
    if snapshot.get("checkpoint_status") != "verified":
        raise RuntimeError(
            "partition-backed runtime requires a marker-v2 registry snapshot"
        )
    if Path(snapshot.get("database", "")).resolve() != database_path.resolve():
        raise RuntimeError("registry restore returned a database path different from the requested path")

    uri = f"file:{database_path.resolve().as_posix()}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=30)
    try:
        connection.execute("PRAGMA query_only=ON")
        corpus = restore_partition_corpus(
            connection,
            repo,
            partition_dir,
            runner=runner,
            registry_snapshot=snapshot,
            allowed_orphan=allowed_orphan,
            allowed_orphans=allowed_orphans,
        )
    finally:
        connection.close()

    return {
        "status": "ready",
        "snapshot_id": snapshot["snapshot_id"],
        "snapshot_tag": snapshot["tag"],
        "partition_checkpoint": snapshot["partition_checkpoint"],
        "partition_corpus": corpus,
        "database": str(database_path),
        "partition_dir": str(partition_dir),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--partitions", required=True)
    args = parser.parse_args()
    result = restore_partitioned_runtime(
        args.repo, args.database, args.partitions
    )
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()


def restore_partitioned_runtime_with_task_preflight(
    repo: str,
    database: str | Path,
    partition_dir: str | Path,
    tasks: list[dict] | tuple[dict, ...],
    runner: Callable = subprocess.run,
) -> dict:
    """Preflight a whole task batch, then restore its catalog plus proven orphans.

    This is a restore-only bootstrap. It never authorizes or starts collection.
    Existing catalog rows must match the durable task CSV provenance exactly;
    only verified task results absent from the catalog are passed as orphans.
    """
    from scripts.storage.task_batch_recovery_preflight import (
        inspect_task_batch_recovery,
    )
    from scripts.storage.task_recovery import task_collection_run_id

    database_path = Path(database)
    snapshot = restore_latest_registry(repo, database_path, runner=runner)
    if snapshot is None or snapshot.get("checkpoint_status") != "verified":
        raise RuntimeError(
            "task-preflight runtime requires a verified marker-v2 registry snapshot"
        )
    if Path(snapshot.get("database", "")).resolve() != database_path.resolve():
        raise RuntimeError("registry restore returned an unexpected database path")

    preflight = inspect_task_batch_recovery(repo, tasks, runner=runner)
    if preflight.get("status") != "verified" or preflight.get("final_inventory_verified") is not True:
        raise RuntimeError(
            "task batch recovery preflight is blocked; refusing partition runtime restore"
        )

    descriptors = preflight["allowed_orphans"]
    uri = f"file:{database_path.resolve().as_posix()}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=30)
    try:
        connection.execute("PRAGMA query_only=ON")
        catalogued_runs = {
            row[0] for row in connection.execute(
                "SELECT run_id FROM observation_partitions"
            )
        }
        orphans = []
        for descriptor in descriptors:
            run_id = task_collection_run_id(descriptor["task_id"])
            if descriptor["run_id"] != run_id:
                raise RuntimeError("task preflight returned an unstable task/run mapping")
            if run_id not in catalogued_runs:
                orphans.append(descriptor)
                continue

            row = connection.execute(
                "SELECT config_json FROM pipeline_runs WHERE run_id=?",
                (run_id,),
            ).fetchone()
            if row is None or not isinstance(row[0], str):
                raise RuntimeError(
                    f"catalogued task partition lacks durable run intent: {run_id}"
                )
            try:
                config = json.loads(row[0])
            except (TypeError, json.JSONDecodeError) as exc:
                raise RuntimeError(
                    f"catalogued task run intent is malformed: {run_id}"
                ) from exc
            marker = config.get("partitioned_wordstat_import") if isinstance(config, dict) else None
            expected = {
                "source_sha256": descriptor["source_sha256"],
                "region_id": descriptor["region_id"],
                "collected_at": descriptor["collected_at"],
                "source_file": descriptor["source_file"],
            }
            if not isinstance(marker, dict) or any(
                marker.get(key) != value for key, value in expected.items()
            ):
                raise RuntimeError(
                    f"catalogued partition provenance differs from durable task result: {run_id}"
                )

        corpus = restore_partition_corpus(
            connection,
            repo,
            partition_dir,
            runner=runner,
            registry_snapshot=snapshot,
            allowed_orphans=orphans or None,
        )
    finally:
        connection.close()

    # Recheck the task namespace after partition restoration. This is not a
    # cross-resource transaction/CAS, but it detects Release inventory drift
    # across the restore window and refuses to report a ready runtime on mismatch.
    final_preflight = inspect_task_batch_recovery(repo, tasks, runner=runner)
    if (
        final_preflight.get("status") != "verified"
        or final_preflight.get("final_inventory_verified") is not True
        or final_preflight.get("allowed_orphans") != descriptors
    ):
        raise RuntimeError(
            "task recovery evidence changed during partition restore; runtime is not ready"
        )

    return {
        "status": "ready",
        "snapshot_id": snapshot["snapshot_id"],
        "snapshot_tag": snapshot["tag"],
        "partition_checkpoint": snapshot["partition_checkpoint"],
        "partition_corpus": corpus,
        "database": str(database_path),
        "partition_dir": str(partition_dir),
        "task_preflight": preflight,
        "final_task_preflight": final_preflight,
        "allowed_orphan_count": len(orphans),
        "recollection_authorized": False,
    }
