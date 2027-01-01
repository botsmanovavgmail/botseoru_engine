"""Safe lifecycle bridge for one restored Wordstat task result.

The task CSV and its durable provenance must already have been restored from
the task-result store and must remain outside the scratch workspace.
"""
from __future__ import annotations

import hashlib
import os
import re
import sqlite3
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Callable

from common.config import canonical_region_id

from scripts.storage.task_recovery import task_collection_run_id
from scripts.storage.task_result_store import restore_task_provenance, restore_task_result

from scripts.storage.partitioned_runtime_restore import restore_partitioned_runtime
from scripts.storage.partitioned_wordstat_import_coordinator import (
    import_restored_task_result_csv,
)
from scripts.storage.partitioned_runtime_workspace import (
    cleanup_runtime_workspace,
    create_runtime_workspace,
    validate_runtime_workspace,
)
from scripts.storage.registry_snapshot_store import (
    _validate_snapshot_id,
    restore_latest_registry,
    upload_registry_snapshot,
)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def import_task_result_and_publish_snapshot(
    *,
    repo: str,
    workspace_parent: str | Path,
    task_result_csv: str | Path,
    task_id: str,
    run_id: str,
    region_id: str,
    collected_at: str,
    source_file: str,
    verified_at: str,
    snapshot_id: str,
    expected_parent_snapshot_id: str | None,
    allow_empty: bool = False,
    runner: Callable = subprocess.run,
) -> dict[str, Any]:
    """Restore, import, publish and independently verify one task result.

    This function never calls a collector or Wordstat API. The caller must
    restore the task-result CSV and provenance first. On any failure, scratch
    is deliberately retained and its path is included in the raised error.
    """
    source = Path(task_result_csv)
    if not isinstance(task_id, str) or not task_id:
        raise ValueError("task_id is required to bind the lifecycle to a durable task intent")
    if task_collection_run_id(task_id) != run_id:
        raise ValueError("run_id does not match the stable collection run ID for task_id")
    if not source.is_file() or source.is_symlink():
        raise FileNotFoundError(
            f"durable restored task-result CSV is missing or unsafe: {source}"
        )
    _validate_snapshot_id(snapshot_id)
    if expected_parent_snapshot_id is None:
        raise ValueError("expected_parent_snapshot_id is required for partition-backed lifecycle")
    _validate_snapshot_id(expected_parent_snapshot_id)
    parent_path = Path(workspace_parent).resolve(strict=True)
    source_path = source.resolve(strict=True)
    if os.path.commonpath((str(parent_path), str(source_path))) == str(parent_path):
        raise ValueError("task-result CSV must remain outside the scratch workspace parent")
    if snapshot_id == expected_parent_snapshot_id:
        raise ValueError("child snapshot_id must differ from expected_parent_snapshot_id")

    # Re-fetch the durable result and provenance from their task-keyed Releases.
    # The caller-provided path is accepted only as a byte-identical convenience
    # copy; it is never trusted as the sole proof of task identity.
    verified_result_dir = tempfile.TemporaryDirectory(
        prefix="wordstat-verified-task-result-", dir=source.parent,
    )
    try:
        verified_source = restore_task_result(repo, task_id, verified_result_dir.name, runner=runner)
        durable_provenance = restore_task_provenance(repo, task_id, runner=runner)
        if verified_source is None or durable_provenance is None:
            raise RuntimeError("durable task-result CSV or schema-v3 task provenance is unavailable")
        expected_provenance = {
            "region_id": canonical_region_id(region_id),
            "collected_at": collected_at,
            "source_file": source_file,
        }
        if durable_provenance != expected_provenance:
            raise RuntimeError("lifecycle arguments differ from the durable task-intent provenance")
        if _sha256_file(verified_source) != _sha256_file(source):
            raise RuntimeError("caller task-result CSV differs from the independently restored durable result")
        source = Path(verified_source)
        if os.path.commonpath((str(parent_path), str(source.resolve(strict=True)))) == str(parent_path):
            raise ValueError("verified durable task-result CSV must remain outside the scratch workspace parent")
    except Exception:
        verified_result_dir.cleanup()
        raise

    try:
        workspace = create_runtime_workspace(workspace_parent)
    except Exception:
        verified_result_dir.cleanup()
        raise
    try:
        validate_runtime_workspace(workspace)
        runtime = restore_partitioned_runtime(
            repo,
            workspace.database,
            workspace.partition_dir,
            runner=runner,
            allowed_orphan={
                "run_id": run_id,
                "source_sha256": _sha256_file(source),
                "region_id": canonical_region_id(region_id),
                "collected_at": collected_at,
                "source_file": source_file,
            },
        )
        parent_snapshot_id = runtime["snapshot_id"]
        source_digest = _sha256_file(source)
        rebase_snapshot_id = "rebase-" + hashlib.sha256(
            f"{snapshot_id}\\0{parent_snapshot_id}\\0{run_id}\\0{source_digest}".encode("utf-8")
        ).hexdigest()[:32]
        _validate_snapshot_id(rebase_snapshot_id)
        inventory_before = runtime.get("partition_corpus", {}).get("remote_inventory_before", {})
        inventory_after = runtime.get("partition_corpus", {}).get("remote_inventory_after", {})
        rebase_inputs_verified = (
            inventory_before.get("allowlisted_orphans_checked") in {0, 1}
            and inventory_after.get("allowlisted_orphans_checked") ==
                inventory_before.get("allowlisted_orphans_checked")
        )
        child_already_published = parent_snapshot_id in {snapshot_id, rebase_snapshot_id}
        effective_snapshot_id = parent_snapshot_id if child_already_published else snapshot_id
        if not child_already_published and parent_snapshot_id != expected_parent_snapshot_id:
            if rebase_inputs_verified:
                effective_snapshot_id = rebase_snapshot_id
            else:
                raise RuntimeError(
                    "registry publication conflict: a different committed child is now latest; "
                    f"expected_parent={expected_parent_snapshot_id!r}, "
                    f"latest_snapshot={parent_snapshot_id!r}, "
                    f"requested_child={snapshot_id!r}. No task-bound orphan was proven; "
                    "retain the task-result CSV and do not recollect."
                )

        connection = sqlite3.connect(workspace.database, timeout=30)
        try:
            imported = import_restored_task_result_csv(
                connection,
                source,
                workspace.partition_dir,
                run_id,
                region_id,
                repo,
                collected_at=collected_at,
                source_file=source_file,
                verified_at=verified_at,
                allow_empty=allow_empty,
                runner=runner,
            )
            checkpoint = connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            if checkpoint is None or checkpoint[0] != 0:
                raise RuntimeError("registry SQLite WAL checkpoint is busy; refusing snapshot publication")
            connection.commit()
        finally:
            connection.close()

        if imported.get("status") != "succeeded":
            raise RuntimeError("partitioned task import did not reach succeeded state")
        if child_already_published:
            if imported.get("idempotent_retry") is not True:
                raise RuntimeError("existing child snapshot does not contain a verified idempotent task retry")
            expected_database_sha256 = _sha256_file(workspace.database)
        else:
            validate_runtime_workspace(workspace)
            published = upload_registry_snapshot(
                repo,
                effective_snapshot_id,
                workspace.database,
                runner=runner,
                expected_parent_snapshot_id=parent_snapshot_id,
            )
            if published.get("commit_marker_verified") is not True:
                raise RuntimeError("registry snapshot publisher did not verify its commit marker")
            expected_database_sha256 = published.get("sha256")
            if not isinstance(expected_database_sha256, str) or len(expected_database_sha256) != 64:
                raise RuntimeError("registry snapshot publisher returned no valid database SHA-256")

        # Independent restore/readback: do not infer durability from upload
        # success or from the commit-marker flag alone.
        readback_path = workspace.root / "published-child-readback.sqlite"
        readback = restore_latest_registry(repo, readback_path, runner=runner)
        if readback is None or readback.get("snapshot_id") != effective_snapshot_id:
            raise RuntimeError("published child snapshot was not the latest restorable snapshot")
        if readback.get("checkpoint_status") != "verified":
            raise RuntimeError("published child snapshot readback is not marker-v2 verified")
        if readback.get("database_sha256") != expected_database_sha256:
            raise RuntimeError("published child snapshot readback checksum differs from the expected database bytes")

        validate_runtime_workspace(workspace)
        cleanup_runtime_workspace(
            workspace,
            verified_snapshot_id=readback["snapshot_id"],
        )
        verified_result_dir.cleanup()
        return {
            "status": "published_and_readback_verified",
            "run_id": run_id,
            "parent_snapshot_id": parent_snapshot_id,
            "snapshot_id": readback["snapshot_id"],
            "requested_snapshot_id": snapshot_id,
            "database_sha256": readback["database_sha256"],
            "import": imported,
            "workspace_cleaned": True,
            "idempotent_snapshot_retry": child_already_published,
        }
    except Exception as exc:
        verified_result_dir.cleanup()
        # Keep the scratch area for diagnosis/recovery. The durable task-result
        # CSV remains the retry source; callers must never recollect on this
        # exception alone.
        raise RuntimeError(
            f"partitioned task-result lifecycle failed; scratch retained at {workspace.root}; "
            "retry from the durable task-result CSV and provenance, not from a new API collection"
        ) from exc



def import_task_batch_and_publish_snapshot(
    *,
    repo: str,
    workspace_parent: str | Path,
    task_ids: list[str] | tuple[str, ...],
    batch_run_id: str,
    verified_at: str,
    snapshot_id: str,
    allow_empty: bool = False,
    runner: Callable = subprocess.run,
) -> dict[str, Any]:
    """Import a fully staged durable task batch and publish one registry snapshot.

    All task CSVs are restored and verified before the runtime is created. One
    registry database and one complete partition corpus are then used for every
    task; exactly one child registry snapshot is published after all imports.
    This function never collects data or calls Wordstat.
    """
    from scripts.storage.partitioned_runtime_restore import (
        restore_partitioned_runtime_with_task_preflight,
    )

    if not isinstance(task_ids, (list, tuple)) or not task_ids:
        raise ValueError("task_ids must be a non-empty list or tuple")
    if any(not isinstance(task_id, str) or not task_id for task_id in task_ids):
        raise ValueError("every task_id must be a non-empty string")
    normalized_ids = list(task_ids)
    if len(set(normalized_ids)) != len(normalized_ids):
        raise ValueError("task_ids must be unique")
    if not isinstance(batch_run_id, str) or not batch_run_id:
        raise ValueError("batch_run_id must be a non-empty string")
    if not isinstance(verified_at, str) or not verified_at.strip():
        raise ValueError("verified_at must be a non-empty timestamp")
    if type(allow_empty) is not bool:
        raise ValueError("allow_empty must be boolean")
    _validate_snapshot_id(snapshot_id)

    parent = Path(workspace_parent).resolve(strict=True)
    if not parent.is_dir():
        raise NotADirectoryError(parent)
    source_parent = parent.parent
    if source_parent == parent:
        raise RuntimeError("cannot place durable task staging outside workspace parent")
    staged_temp = tempfile.TemporaryDirectory(
        prefix="wordstat-batch-task-results-", dir=source_parent,
    )
    staged_root = Path(staged_temp.name)
    staged: dict[str, Path] = {}
    descriptors: dict[str, dict] = {}
    workspace = None
    try:
        # Inspect the complete batch first, then independently restore each
        # exact CSV into a directory disjoint from the runtime workspace.
        from scripts.storage.task_batch_recovery_preflight import (
            inspect_task_batch_recovery,
        )
        preflight = inspect_task_batch_recovery(
            repo, [{"task_id": task_id} for task_id in normalized_ids],
            runner=runner,
        )
        if (
            preflight.get("status") != "verified"
            or preflight.get("final_inventory_verified") is not True
            or len(preflight.get("allowed_orphans", [])) != len(normalized_ids)
        ):
            raise RuntimeError(
                "every batch task must have a fully verified durable result before partition import"
            )
        descriptors = {
            item["task_id"]: item for item in preflight["allowed_orphans"]
        }
        for task_id in normalized_ids:
            descriptor = descriptors.get(task_id)
            if descriptor is None:
                raise RuntimeError(f"durable task result is absent from verified batch: {task_id}")
            restored = restore_task_result(
                repo, task_id, staged_root, runner=runner,
            )
            if restored is None or restored.is_symlink() or not restored.is_file():
                raise RuntimeError(f"durable task CSV could not be restored safely: {task_id}")
            if _sha256_file(restored) != descriptor["source_sha256"]:
                raise RuntimeError(f"restored task CSV digest differs from preflight: {task_id}")
            staged[task_id] = restored

        # Create one isolated workspace for the whole batch. The preflight
        # runtime restore proves all existing catalog entries and task-bound
        # orphan partitions before any central catalog mutation occurs.
        from scripts.storage.partitioned_runtime_workspace import (
            create_runtime_workspace,
            validate_runtime_workspace,
            cleanup_runtime_workspace,
        )
        workspace = create_runtime_workspace(parent)
        validate_runtime_workspace(workspace)
        runtime = restore_partitioned_runtime_with_task_preflight(
            repo,
            workspace.database,
            workspace.partition_dir,
            [{"task_id": task_id} for task_id in normalized_ids],
            runner=runner,
        )
        parent_snapshot_id = runtime["snapshot_id"]

        connection = sqlite3.connect(workspace.database, timeout=30)
        try:
            imports = []
            for task_id in normalized_ids:
                descriptor = descriptors[task_id]
                imported = import_restored_task_result_csv(
                    connection,
                    staged[task_id],
                    workspace.partition_dir,
                    descriptor["run_id"],
                    descriptor["region_id"],
                    repo,
                    collected_at=descriptor["collected_at"],
                    source_file=descriptor["source_file"],
                    verified_at=verified_at,
                    allow_empty=allow_empty,
                    runner=runner,
                    allowed_orphans=preflight["allowed_orphans"],
                )
                if imported.get("status") != "succeeded":
                    raise RuntimeError(
                        f"partition-first import did not succeed for task {task_id}"
                    )
                imports.append({
                    "task_id": task_id,
                    "run_id": descriptor["run_id"],
                    "import": imported,
                })
            checkpoint = connection.execute(
                "PRAGMA wal_checkpoint(TRUNCATE)"
            ).fetchone()
            if checkpoint is None or checkpoint[0] != 0:
                raise RuntimeError(
                    "registry SQLite WAL checkpoint is busy; refusing batch snapshot publication"
                )
            connection.commit()
        finally:
            connection.close()

        # Rehydrate the authoritative queue journal only after every task
        # partition and child lineage has been imported. A crash may leave
        # success transitions durable before the corresponding child snapshot;
        # replaying them before import would fail the lineage guard.
        regions = {str(item["region_id"]) for item in descriptors.values()}
        if len(regions) != 1:
            raise RuntimeError("verified batch task results span multiple regions")
        region_id = next(iter(regions))
        stream_id = f"semantic-expansion-region-{region_id}"
        from scripts.storage.task_run_catalog import (
            _apply_queue_event,
            _verify_lineage_before_success_transition,
            ensure_batch_task_schema,
        )
        from scripts.storage.queue_journal_release_store import read_queue_events
        from scripts.storage.queue_journal_cursor_store import replay_queue_events
        ensure_batch_task_schema(workspace.database)
        queue_events = read_queue_events(repo, stream_id, runner=runner)
        # The durable journal may already contain one or more task outcomes
        # from a prior interrupted activation. They are replayed only now,
        # after all corresponding child runs and partitions have been restored.
        # Keep the batch claim exact; replay itself validates every transition,
        # event-chain precondition and successful-child lineage.
        batch_events = [
            event for event in queue_events
            if isinstance(event.get("payload"), dict)
            and event["payload"].get("batch_run_id") == batch_run_id
        ]
        created_events = [
            event for event in batch_events
            if event.get("event_type") == "batch_created"
        ]
        if (
            len(created_events) != 1
            or created_events[0].get("payload", {}).get("task_ids") != normalized_ids
        ):
            raise RuntimeError(
                "batch journal does not contain exactly one matching batch_created event; "
                "retain durable task CSVs and recover the existing batch without recollection"
            )
        replay_result = replay_queue_events(
            workspace.database,
            stream_id,
            queue_events,
            _apply_queue_event,
            transaction_guard=_verify_lineage_before_success_transition,
        )
        connection = sqlite3.connect(workspace.database, timeout=30)
        try:
            batch = connection.execute(
                "SELECT stage, status FROM pipeline_runs WHERE run_id=?",
                (batch_run_id,),
            ).fetchone()
            associations = {
                row[0] for row in connection.execute(
                    "SELECT task_id FROM semantic_expansion_batch_tasks WHERE batch_run_id=?",
                    (batch_run_id,),
                ).fetchall()
            }
            if (
                batch is None or batch[0] != "semantic_expansion_batch"
                or associations != set(normalized_ids)
            ):
                raise RuntimeError(
                    "replayed queue journal does not contain the exact batch/task set"
                )
            replayed_status = batch[1]
            expected_outcomes = {
                row[0]: row[1] for row in connection.execute(
                    "SELECT task_id, outcome FROM semantic_expansion_batch_tasks "
                    "WHERE batch_run_id=?", (batch_run_id,),
                ).fetchall()
            }
        finally:
            connection.close()
        if replayed_status != "running":
            from scripts.storage.batch_terminal_verifier import inspect_batch_terminal_state
            terminal = inspect_batch_terminal_state(
                workspace.database, batch_run_id, normalized_ids, queue_events,
                expected_outcomes=expected_outcomes,
            )
            if terminal.get("status") != "already_finalized_verified":
                raise RuntimeError(
                    "replayed batch is terminal but its journal state is not independently verified: "
                    f"{terminal.get('reason', terminal.get('status'))}"
                )
        finally:
            connection.close()

        # Recheck durable task evidence after all partition imports and
        # before committing the one batch registry snapshot.
        final_preflight = inspect_task_batch_recovery(
            repo, [{"task_id": task_id} for task_id in normalized_ids],
            runner=runner,
        )
        if (
            final_preflight.get("status") != "verified"
            or final_preflight.get("final_inventory_verified") is not True
            or final_preflight.get("allowed_orphans") != preflight.get("allowed_orphans")
        ):
            raise RuntimeError(
                "durable task evidence changed during batch import; refusing registry snapshot"
            )

        validate_runtime_workspace(workspace)
        if parent_snapshot_id == snapshot_id:
            # Retry after a crash that happened after snapshot publication:
            # verify the restored child instead of uploading immutable assets
            # under the same tag a second time.
            expected_database_sha256 = _sha256_file(workspace.database)
        else:
            published = upload_registry_snapshot(
                repo,
                snapshot_id,
                workspace.database,
                runner=runner,
                expected_parent_snapshot_id=parent_snapshot_id,
            )
            if published.get("commit_marker_verified") is not True:
                raise RuntimeError("batch registry snapshot commit marker was not verified")
            expected_database_sha256 = published.get("sha256")
        if (
            not isinstance(expected_database_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", expected_database_sha256) is None
        ):
            raise RuntimeError("batch registry snapshot publisher returned an invalid database digest")

        readback_path = workspace.root / "batch-child-readback.sqlite"
        readback = restore_latest_registry(repo, readback_path, runner=runner)
        if (
            readback is None
            or readback.get("snapshot_id") != snapshot_id
            or readback.get("checkpoint_status") != "verified"
            or readback.get("database_sha256") != expected_database_sha256
        ):
            raise RuntimeError(
                "batch registry snapshot failed independent latest-snapshot readback"
            )

        validate_runtime_workspace(workspace)
        cleanup_runtime_workspace(
            workspace, verified_snapshot_id=readback["snapshot_id"],
        )
        return {
            "status": "published_and_readback_verified",
            "snapshot_id": readback["snapshot_id"],
            "parent_snapshot_id": parent_snapshot_id,
            "database_sha256": readback["database_sha256"],
            "task_count": len(normalized_ids),
            "batch_run_id": batch_run_id,
            "queue_replay": replay_result,
            "imports": imports,
            "final_task_preflight": final_preflight,
            "idempotent_snapshot_retry": parent_snapshot_id == snapshot_id,
            "workspace_cleaned": True,
            "recollection_authorized": False,
        }
    except Exception as exc:
        location = f"; scratch retained at {workspace.root}" if workspace is not None else ""
        raise RuntimeError(
            "partitioned task batch lifecycle failed; retain durable task results "
            "and retry from them, never recollect solely because of this failure"
            + location
        ) from exc
    finally:
        staged_temp.cleanup()



def activate_published_batch_snapshot(
    *,
    repo: str,
    snapshot_id: str,
    database: str | Path,
    partition_dir: str | Path,
    task_ids: list[str] | tuple[str, ...],
    batch_run_id: str,
    runner: Callable = subprocess.run,
) -> dict[str, Any]:
    """Restore a published batch snapshot and its full corpus into active paths.

    This is the explicit handoff from isolated batch import to a worker's active
    registry. It does not journal queue success; callers may do so only after
    this function returns successfully.
    """
    from scripts.storage.partitioned_runtime_restore import restore_partitioned_runtime
    from scripts.storage.task_recovery import task_collection_run_id

    _validate_snapshot_id(snapshot_id)
    if not isinstance(task_ids, (list, tuple)) or not task_ids:
        raise ValueError("task_ids must be a non-empty list or tuple")
    normalized_ids = list(task_ids)
    if (
        any(not isinstance(task_id, str) or not task_id for task_id in normalized_ids)
        or len(set(normalized_ids)) != len(normalized_ids)
    ):
        raise ValueError("task_ids must be non-empty and unique")

    if not isinstance(batch_run_id, str) or not batch_run_id:
        raise ValueError("batch_run_id must be a non-empty string")

    # The batch-import lifecycle currently builds its registry in an isolated
    # workspace from the latest published parent snapshot. That snapshot may
    # not contain the worker's newly-created batch journal rows. Verify the
    # exact child snapshot in a disposable path before touching active paths.
    from scripts.storage.registry_snapshot_store import restore_latest_registry
    with tempfile.TemporaryDirectory(prefix="wordstat-batch-handoff-preflight-") as temp:
        probe = Path(temp) / "registry.sqlite"
        preview = restore_latest_registry(repo, probe, runner=runner)
        if preview is None or preview.get("snapshot_id") != snapshot_id:
            raise RuntimeError(
                "published batch snapshot is not the latest verified registry snapshot"
            )
        probe_connection = sqlite3.connect(
            f"file:{probe.resolve().as_posix()}?mode=ro", uri=True, timeout=30,
        )
        try:
            batch = probe_connection.execute(
                "SELECT stage, status FROM pipeline_runs WHERE run_id=?",
                (batch_run_id,),
            ).fetchone()
            if batch is None or batch[0] != "semantic_expansion_batch":
                raise RuntimeError(
                    "published batch snapshot does not contain the expected batch journal; "
                    "refusing to overwrite the worker registry"
                )
            batch_status = batch[1]
            batch_tasks = {
                row[0]: row[1] for row in probe_connection.execute(
                    "SELECT task_id, outcome FROM semantic_expansion_batch_tasks "
                    "WHERE batch_run_id=?", (batch_run_id,),
                ).fetchall()
            }
            if set(batch_tasks) != set(normalized_ids):
                raise RuntimeError(
                    "published batch snapshot has a different task association set"
                )
        finally:
            probe_connection.close()

        if batch_status != "running":
            from scripts.storage.batch_terminal_verifier import inspect_batch_terminal_state
            from scripts.storage.queue_journal_release_store import read_queue_events
            from scripts.storage.task_run_catalog import _task_region_id
            regions = {_task_region_id(probe, task_id) for task_id in normalized_ids}
            if len(regions) != 1:
                raise RuntimeError("batch task set spans multiple queue regions")
            events = read_queue_events(
                repo, f"semantic-expansion-region-{next(iter(regions))}", runner=runner,
            )
            terminal = inspect_batch_terminal_state(
                probe, batch_run_id, normalized_ids, events,
                expected_outcomes=batch_tasks,
            )
            if terminal.get("status") != "already_finalized_verified":
                raise RuntimeError(
                    "terminal batch snapshot is not independently verified; refusing activation"
                )

    runtime = restore_partitioned_runtime(
        repo, database, partition_dir, runner=runner,
    )
    if runtime.get("snapshot_id") != snapshot_id:
        raise RuntimeError(
            "active runtime restored a different registry snapshot; refusing task success"
        )

    database_path = Path(database).resolve(strict=True)
    uri = f"file:{database_path.as_posix()}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=30)
    try:
        connection.execute("PRAGMA query_only=ON")
        verified_tasks = []
        for task_id in normalized_ids:
            run_id = task_collection_run_id(task_id)
            run = connection.execute(
                "SELECT stage, status FROM pipeline_runs WHERE run_id=?",
                (run_id,),
            ).fetchone()
            partition = connection.execute(
                "SELECT run_id, row_count, sha256, locator FROM observation_partitions "
                "WHERE run_id=?",
                (run_id,),
            ).fetchone()
            if (
                run is None or run[0] != "wordstat_collection" or run[1] != "succeeded"
                or partition is None
            ):
                raise RuntimeError(
                    f"active snapshot does not contain a succeeded catalogued task run: {task_id}"
                )
            verified_tasks.append({
                "task_id": task_id,
                "run_id": run_id,
                "row_count": partition[1],
                "sha256": partition[2],
                "locator": partition[3],
            })
    finally:
        connection.close()

    return {
        "status": "active_runtime_verified",
        "snapshot_id": snapshot_id,
        "database": str(database_path),
        "partition_dir": str(Path(partition_dir).resolve(strict=True)),
        "task_count": len(verified_tasks),
        "tasks": verified_tasks,
        "task_success_journaling_authorized": batch_status == "running",
        "already_finalized_verified": batch_status != "running",
    }
