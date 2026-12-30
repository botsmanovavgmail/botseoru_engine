"""Partition-first coordinator for an already-restored Wordstat task-result CSV.

The coordinator deliberately does not collect data or modify task-result
recovery state. Its caller must first restore the durable task result, and must
provide a complete local partition corpus before catalog-wide verification.
"""
from __future__ import annotations

import csv
import hashlib
import json
import re
import sqlite3
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Callable

from common.config import canonical_region_id
from scripts.importers.wordstat_importer import keyword_id_for, normalize_query, parse_count
from scripts.storage.github_release_store import download_partition, upload_partition
from scripts.storage.partition_corpus_restore import _verify_remote_inventory
from scripts.storage.observation_catalog import (
    ensure_catalog_schema,
    register_streaming_partition_catalog,
    verify_lineage_observation_index,
    verify_partition_catalog,
)
from scripts.storage.streaming_wordstat_partition_writer import (
    restore_first_csv_partition,
    write_csv_partition,
)

_MARKER = "partitioned_wordstat_import"
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")
_REQUIRED_HEADERS = {
    "Базовый запрос",
    "Поисковая фраза",
    "Количество показов (в месяц)",
}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _validate_text(value: str, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value


def _register_keyword_metadata(
    connection: sqlite3.Connection, csv_path: Path, timestamp: str,
) -> int:
    """Insert only keyword dictionary metadata; never write observation payload."""
    inserted = 0
    with csv_path.open("r", encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, delimiter=";")
        if not reader.fieldnames or not _REQUIRED_HEADERS.issubset(set(reader.fieldnames)):
            raise ValueError("CSV headers do not match the Wordstat export format")
        seen: dict[str, str] = {}
        for row in reader:
            query = " ".join((row.get("Поисковая фраза") or "").split())
            base_phrase = " ".join((row.get("Базовый запрос") or "").split())
            if not query or not base_phrase:
                continue
            try:
                parse_count(row.get("Количество показов (в месяц)", ""))
            except ValueError:
                continue
            normalized = normalize_query(query)
            keyword_id = keyword_id_for(normalized)
            prior = seen.get(keyword_id)
            if prior is not None and prior != normalized:
                raise RuntimeError("keyword ID collision inside source CSV")
            seen[keyword_id] = normalized
            before = connection.total_changes
            connection.execute(
                """INSERT OR IGNORE INTO keywords(
                       keyword_id, normalized_query, display_query, first_seen_at, created_at
                   ) VALUES (?, ?, ?, ?, ?)""",
                (keyword_id, normalized, query, timestamp, timestamp),
            )
            keyword = connection.execute(
                "SELECT normalized_query FROM keywords WHERE keyword_id=?",
                (keyword_id,),
            ).fetchone()
            if keyword is None or keyword[0] != normalized:
                raise RuntimeError("existing keyword metadata conflicts with source CSV")
            inserted += connection.total_changes - before
    return inserted


def _prepare_run_intent(
    connection: sqlite3.Connection, *, run_id: str, source_sha256: str,
    region_id: str, collected_at: str, source_file: str,
) -> bool:
    """Bind source identity; return True for an already-finalized verified run."""
    if connection.in_transaction:
        raise RuntimeError("coordinator requires a connection with no active transaction")
    connection.execute("BEGIN IMMEDIATE")
    try:
        row = connection.execute(
            "SELECT stage, status, config_json FROM pipeline_runs WHERE run_id=?",
            (run_id,),
        ).fetchone()
        intent = {
            "source_sha256": source_sha256,
            "region_id": region_id,
            "collected_at": collected_at,
            "source_file": source_file,
            "state": "prepared",
        }
        if row is None:
            config = {"source": "task_result_csv", _MARKER: intent}
            connection.execute(
                """INSERT INTO pipeline_runs(
                       run_id, stage, status, started_at, config_json
                   ) VALUES (?, 'wordstat_collection', 'running', ?, ?)""",
                (run_id, collected_at, json.dumps(config, sort_keys=True, separators=(",", ":"))),
            )
        else:
            if row[0] != "wordstat_collection" or row[1] not in {"running", "succeeded"}:
                raise RuntimeError("run_id is not an active or finalized partition-first import")
            try:
                config = json.loads(row[2] or "{}")
            except (TypeError, json.JSONDecodeError) as exc:
                raise RuntimeError("existing pipeline run config is malformed") from exc
            marker = config.get(_MARKER) if isinstance(config, dict) else None
            if not isinstance(marker, dict):
                raise RuntimeError("existing run has no partition-first durable intent")
            for key in ("source_sha256", "region_id", "collected_at", "source_file"):
                if marker.get(key) != intent[key]:
                    raise RuntimeError(f"run intent mismatch for {key}")
            already_succeeded = row[1] == "succeeded"
            if already_succeeded and marker.get("state") != "verified":
                raise RuntimeError("succeeded run lacks a verified partition-first marker")
        connection.commit()
        return bool(row is not None and row[1] == "succeeded")
    except Exception:
        connection.rollback()
        raise


def _bind_partition_result(
    connection: sqlite3.Connection, metadata: dict[str, Any],
) -> None:
    """Persist parse results before publishing/registering the remote partition."""
    connection.execute("BEGIN IMMEDIATE")
    try:
        row = connection.execute(
            "SELECT status, config_json FROM pipeline_runs WHERE run_id=?",
            (metadata["run_id"],),
        ).fetchone()
        if row is None or row[0] != "running":
            raise RuntimeError("partition result requires a running durable pipeline intent")
        config = json.loads(row[1] or "{}")
        marker = config.get(_MARKER) if isinstance(config, dict) else None
        if not isinstance(marker, dict):
            raise RuntimeError("partition-first intent marker is missing")
        expected = {
            "source_sha256": metadata["source_sha256"],
            "region_id": metadata["region_id"],
            "collected_at": metadata["collected_at"],
            "source_file": metadata["source_file"],
        }
        if any(marker.get(key) != value for key, value in expected.items()):
            raise RuntimeError("partition result differs from the durable source intent")
        completed = {
            **marker,
            "row_count": metadata["rows"],
            "skipped_rows": metadata["skipped_rows"],
            "partition_sha256": metadata["sha256"],
            "state": "partitioned",
        }
        for key in ("row_count", "skipped_rows", "partition_sha256"):
            prior = marker.get(key)
            if prior is not None and prior != completed[key]:
                raise RuntimeError(f"retry produced different partition {key}")
        config[_MARKER] = completed
        connection.execute(
            "UPDATE pipeline_runs SET config_json=? WHERE run_id=? AND status='running'",
            (json.dumps(config, sort_keys=True, separators=(",", ":")), metadata["run_id"]),
        )
        connection.commit()
    except Exception:
        connection.rollback()
        raise



def _pending_allowed_orphans(
    connection: sqlite3.Connection,
    allowed_orphans: list[dict] | tuple[dict, ...] | None,
) -> list[dict] | None:
    """Return only task-bound orphan descriptors not yet present in the catalog."""
    if allowed_orphans is None:
        return None
    if not isinstance(allowed_orphans, (list, tuple)) or not allowed_orphans:
        raise ValueError("allowed_orphans must be a non-empty list or tuple")
    seen_tasks: set[str] = set()
    seen_runs: set[str] = set()
    pending = []
    catalogued = {
        row[0] for row in connection.execute(
            "SELECT run_id FROM observation_partitions"
        )
    }
    for descriptor in allowed_orphans:
        if not isinstance(descriptor, dict):
            raise ValueError("every allowed orphan descriptor must be an object")
        task_id = descriptor.get("task_id")
        run_id = descriptor.get("run_id")
        if (
            not isinstance(task_id, str) or not task_id
            or not isinstance(run_id, str) or not run_id
            or task_id in seen_tasks or run_id in seen_runs
        ):
            raise ValueError("allowed orphan task/run identities must be unique and non-empty")
        seen_tasks.add(task_id)
        seen_runs.add(run_id)
        if run_id not in catalogued:
            pending.append(descriptor)
    return pending or None

def import_restored_task_result_csv(
    connection: sqlite3.Connection,
    csv_path: str | Path,
    partition_dir: str | Path,
    run_id: str,
    region_id: str,
    repo: str,
    *,
    collected_at: str,
    source_file: str,
    verified_at: str,
    allow_empty: bool = False,
    runner: Callable = subprocess.run,
    allowed_orphans: list[dict] | tuple[dict, ...] | None = None,
) -> dict[str, Any]:
    """Build and publish one payload-free partition from a restored task CSV.

    Required precondition: task_result_store has already restored and verified
    the CSV, so this function must never trigger a Wordstat API request. The
    supplied partition_dir must contain the complete corpus named by the
    central catalog, not merely the new run.
    """
    source = Path(csv_path)
    if not source.is_file() or source.is_symlink():
        raise FileNotFoundError(f"restored task-result CSV is missing or unsafe: {source}")
    run_id = _validate_text(run_id, "run_id")
    if _RUN_ID_RE.fullmatch(run_id) is None:
        raise ValueError("run_id contains unsupported characters for a partition Release")
    if not isinstance(repo, str) or repo.count("/") != 1 or any(not part for part in repo.split("/")):
        raise ValueError("repo must be an owner/name repository")
    region_id = canonical_region_id(_validate_text(region_id, "region_id"))
    collected_at = _validate_text(collected_at, "collected_at")
    source_file = _validate_text(source_file, "source_file")
    verified_at = _validate_text(verified_at, "verified_at")
    if type(allow_empty) is not bool:
        raise ValueError("allow_empty must be boolean")
    if connection.in_transaction:
        raise RuntimeError("coordinator requires a connection with no active transaction")

    source_digest = _sha256(source)
    already_succeeded = _prepare_run_intent(
        connection, run_id=run_id, source_sha256=source_digest,
        region_id=region_id, collected_at=collected_at, source_file=source_file,
    )

    # A crash can occur after the child run is finalized but before the parent
    # batch records task success. Treat that retry as verification, not a new
    # import: never rewrite metadata or attempt to register a succeeded run.
    if already_succeeded:
        restored_success = restore_first_csv_partition(
            partition_dir, run_id, region_id, repo,
            collected_at=collected_at, source_file=source_file,
            expected_source_sha256=source_digest, runner=runner,
        )
        if restored_success is None:
            raise RuntimeError("succeeded partition-first run has no restorable Release")
        metadata = restored_success["partition"]
        row = connection.execute(
            "SELECT config_json FROM pipeline_runs WHERE run_id=?", (run_id,)
        ).fetchone()
        config = json.loads(row[0] or "{}")
        marker = config.get(_MARKER) if isinstance(config, dict) else None
        if not isinstance(marker, dict) or any(
            marker.get(key) != value for key, value in {
                "row_count": metadata["rows"],
                "skipped_rows": metadata["skipped_rows"],
                "partition_sha256": metadata["sha256"],
                "state": "verified",
            }.items()
        ):
            raise RuntimeError("finalized run marker differs from its restored partition")
        if _verify_remote_inventory(
            connection, repo, runner,
            allowed_orphans=_pending_allowed_orphans(connection, allowed_orphans),
        ) is None:
            raise RuntimeError("remote partition inventory verification returned no result")
        catalog_check = verify_partition_catalog(connection, partition_dir)
        lineage_check = verify_lineage_observation_index(connection)
        return {
            "status": "succeeded",
            "run_id": run_id,
            "partition": metadata,
            "release_manifest": restored_success["release_manifest"],
            "catalog_check": catalog_check,
            "lineage_check": lineage_check,
            "idempotent_retry": True,
        }

    # If a Release already exists, restore it before parsing the CSV or
    # materializing a local partition. This coordinator has no collection/API
    # path: its input must already be a restored durable task result.
    restored = restore_first_csv_partition(
        partition_dir, run_id, region_id, repo,
        collected_at=collected_at, source_file=source_file,
        expected_source_sha256=source_digest, runner=runner,
    )

    # The dictionary is intentionally retained centrally; observation payload
    # remains exclusively in the per-run SQLite partition.
    connection.execute("BEGIN IMMEDIATE")
    try:
        legacy_payload = connection.execute(
            "SELECT 1 FROM keyword_observations WHERE run_id=? LIMIT 1", (run_id,)
        ).fetchone()
        if legacy_payload is not None:
            raise RuntimeError("central observation payload already exists for this run; refusing dual-write")
        _register_keyword_metadata(connection, source, collected_at)
        # Keyword metadata is derived from the CSV too. Re-hash before commit
        # so a file mutation during the metadata pass cannot leave dictionary
        # rows bound to a different source than the durable run intent.
        if _sha256(source) != source_digest:
            raise RuntimeError("task-result CSV changed while keyword metadata was being registered")
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    if restored is None:
        metadata = write_csv_partition(
            source, partition_dir, run_id, region_id,
            collected_at=collected_at, source_file=source_file,
            expected_source_sha256=source_digest, allow_empty=allow_empty,
        )
        from scripts.storage.partitioned_wordstat import register_streaming_partition_manifest
        register_streaming_partition_manifest(partition_dir, metadata)
    else:
        metadata = restored["partition"]
    if metadata["rows"] == 0 and not allow_empty:
        raise RuntimeError("empty partition requires allow_empty=True, including restored Releases")
    _bind_partition_result(connection, metadata)
    release_manifest = (
        restored["release_manifest"] if restored is not None else None
    )
    if release_manifest is None:
        partition_path = Path(partition_dir) / metadata["file"]
        release_manifest = upload_partition(
            repo, run_id, partition_path, runner=runner,
            source_sha256=metadata["source_sha256"],
            provenance={
                "rows": metadata["rows"],
                "region_id": metadata["region_id"],
                "collected_at": metadata["collected_at"],
                "source_file": metadata["source_file"],
                "skipped_rows": metadata["skipped_rows"],
            },
        )

    # Independently download/read back the Release assets. A successful upload
    # response alone is not treated as proof of durable remote availability.
    with tempfile.TemporaryDirectory(prefix="wordstat-partition-readback-") as temp:
        restored, remote_manifest = download_partition(
            repo, run_id, temp, runner=runner, return_manifest=True,
        )
        if restored.name != metadata["file"]:
            raise RuntimeError("Release read-back returned an unexpected partition filename")
        for key in (
            "schema_version", "run_id", "file", "sha256", "source_sha256",
            "rows", "region_id", "collected_at", "source_file", "skipped_rows",
        ):
            expected = 3 if key == "schema_version" else metadata[key]
            if remote_manifest.get(key) != expected:
                raise RuntimeError(f"Release read-back mismatch for {key}")
        if _sha256(restored) != metadata["sha256"]:
            raise RuntimeError("Release read-back partition checksum mismatch")

    ensure_catalog_schema(connection)
    catalog_status = register_streaming_partition_catalog(
        connection, partition_dir, metadata,
        storage_locator=f"gh://{repo}/releases/tag/wordstat-{run_id}",
        release_manifest=remote_manifest, verified_at=verified_at,
    )
    # Reconcile the complete remote Release/ref inventory only after catalog
    # registration. This also permits recovery of a crash-created orphan for
    # this same run, while unrelated orphan/missing Releases still block.
    remote_inventory_check = _verify_remote_inventory(
        connection, repo, runner,
        allowed_orphans=_pending_allowed_orphans(connection, allowed_orphans),
    )

    # These are corpus-wide gates. A partial local directory must fail rather
    # than be mistaken for a complete catalog snapshot.
    catalog_check = verify_partition_catalog(connection, partition_dir)
    lineage_check = verify_lineage_observation_index(connection)

    connection.execute("BEGIN IMMEDIATE")
    try:
        row = connection.execute(
            "SELECT status, config_json FROM pipeline_runs WHERE run_id=?",
            (run_id,),
        ).fetchone()
        if row is None or row[0] != "running":
            raise RuntimeError("run status changed before finalization")
        config = json.loads(row[1] or "{}")
        marker = config.get(_MARKER) if isinstance(config, dict) else None
        if not isinstance(marker, dict) or marker.get("state") != "partitioned":
            raise RuntimeError("durable partition marker is not ready for finalization")
        if marker.get("partition_sha256") != metadata["sha256"]:
            raise RuntimeError("durable partition digest changed before finalization")
        marker = {**marker, "state": "verified"}
        config[_MARKER] = marker
        updated = connection.execute(
            """UPDATE pipeline_runs
               SET status='succeeded', finished_at=?, config_json=?
               WHERE run_id=? AND status='running'""",
            (verified_at, json.dumps(config, sort_keys=True, separators=(",", ":")), run_id),
        )
        if updated.rowcount != 1:
            raise RuntimeError("pipeline run finalization did not update exactly one row")
        connection.commit()
    except Exception:
        connection.rollback()
        raise

    return {
        "status": "succeeded",
        "run_id": run_id,
        "partition": metadata,
        "release_manifest": remote_manifest,
        "catalog_status": catalog_status,
        "catalog_check": catalog_check,
        "lineage_check": lineage_check,
        "remote_inventory_check": remote_inventory_check,
    }
