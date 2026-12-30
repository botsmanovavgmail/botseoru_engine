"""Restore the complete partition corpus named by one restored registry snapshot.

The registry catalog is authoritative. Remote Releases are never used to
expand the expected corpus, and publication to the destination happens only
after every partition and both catalog/lineage gates have passed.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
from pathlib import Path

from common.config import canonical_region_id
from typing import Callable

from scripts.storage.github_release_store import download_partition
from scripts.storage.observation_catalog import (
    verify_lineage_observation_index,
    verify_partition_catalog,
)
from scripts.storage.partitioned_wordstat import adopt_run_partition_file
from scripts.storage.partition_release_inventory import verify_partition_release_inventory
from scripts.storage.registry_snapshot_store import verify_registry_snapshot_binding
from scripts.storage.task_recovery import task_collection_run_id



def _remote_partition_inventory(repo: str, runner: Callable) -> tuple[list[str], list[str]]:
    """Fetch complete, paginated Release and Git-ref inventories via gh api."""
    release_raw = runner(
        ["gh", "api", "--paginate", "--slurp",
         f"repos/{repo}/releases?per_page=100"],
        check=True, capture_output=True, text=True,
    ).stdout
    refs_raw = runner(
        ["gh", "api", "--paginate", "--slurp",
         f"repos/{repo}/git/matching-refs/tags/wordstat-"],
        check=True, capture_output=True, text=True,
    ).stdout
    try:
        release_pages = json.loads(release_raw)
        ref_pages = json.loads(refs_raw)
    except (json.JSONDecodeError, TypeError) as exc:
        raise RuntimeError("GitHub returned malformed paginated partition inventory") from exc
    if not isinstance(release_pages, list) or not isinstance(ref_pages, list):
        raise RuntimeError("GitHub partition inventory response is not a page list")
    releases: list[str] = []
    refs: list[str] = []
    for page in release_pages:
        if not isinstance(page, list):
            raise RuntimeError("GitHub Release inventory page is malformed")
        for item in page:
            if not isinstance(item, dict) or not isinstance(item.get("tag_name"), str):
                raise RuntimeError("GitHub Release inventory entry is malformed")
            tag = item["tag_name"]
            if (tag.startswith("wordstat-")
                    and not tag.startswith(("wordstat-REGISTRY-", "wordstat-TASK-"))):
                if item.get("draft") is not False or item.get("prerelease") is not False:
                    raise RuntimeError(f"Partition Release is not published: {tag}")
                releases.append(tag)
    for page in ref_pages:
        if not isinstance(page, list):
            raise RuntimeError("Git tag-ref inventory page is malformed")
        for item in page:
            if not isinstance(item, dict) or not isinstance(item.get("ref"), str):
                raise RuntimeError("Git tag-ref inventory entry is malformed")
            ref_name = item["ref"]
            if (ref_name.startswith("refs/tags/wordstat-")
                    and not ref_name.startswith((
                        "refs/tags/wordstat-REGISTRY-", "refs/tags/wordstat-TASK-"
                    ))):
                refs.append(ref_name)
    return releases, refs


def _verify_remote_inventory(
    connection: sqlite3.Connection, repo: str, runner: Callable,
    *, allowed_orphan: dict | None = None,
    allowed_orphans: list[dict] | tuple[dict, ...] | None = None,
) -> dict:
    """Verify complete inventory, permitting only explicitly proven task orphans.

    The legacy single-orphan argument remains supported. The batch argument
    requires a one-to-one task_id/run_id mapping. Callers must independently
    restore each task CSV and schema-v3 provenance before supplying descriptors.
    """
    if allowed_orphan is not None and allowed_orphans is not None:
        raise ValueError("use either allowed_orphan or allowed_orphans, not both")
    releases, refs = _remote_partition_inventory(repo, runner)
    if allowed_orphans is not None:
        if not isinstance(allowed_orphans, (list, tuple)) or not allowed_orphans:
            raise ValueError("allowed_orphans must be a non-empty list or tuple")
        descriptors = list(allowed_orphans)
        require_task_binding = True
    elif allowed_orphan is not None:
        descriptors = [allowed_orphan]
        require_task_binding = False
    else:
        descriptors = []
        require_task_binding = False

    required = {"run_id", "source_sha256", "region_id", "collected_at", "source_file"}
    if require_task_binding:
        required.add("task_id")
    seen_tasks: set[str] = set()
    seen_runs: set[str] = set()
    allowed_tags: list[str] = []
    for descriptor in descriptors:
        if not isinstance(descriptor, dict) or set(descriptor) != required:
            raise ValueError("allowed orphan descriptor has missing or unexpected fields")
        run_id = descriptor["run_id"]
        source_sha256 = descriptor["source_sha256"]
        region_id = descriptor["region_id"]
        collected_at = descriptor["collected_at"]
        source_file = descriptor["source_file"]
        if (not isinstance(run_id, str)
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", run_id)
                or not isinstance(source_sha256, str)
                or re.fullmatch(r"[0-9a-f]{64}", source_sha256) is None
                or not isinstance(region_id, str) or not region_id.strip()
                or canonical_region_id(region_id) != region_id
                or not isinstance(collected_at, str) or not collected_at.strip()
                or not isinstance(source_file, str) or not source_file.strip()):
            raise ValueError("allowed orphan task provenance is malformed")
        if require_task_binding:
            task_id = descriptor["task_id"]
            if not isinstance(task_id, str) or not task_id:
                raise ValueError("allowed orphan task_id is malformed")
            if task_collection_run_id(task_id) != run_id:
                raise ValueError("allowed orphan run_id does not match task_id")
            if task_id in seen_tasks or run_id in seen_runs:
                raise ValueError("allowed orphan task_id/run_id mapping is not one-to-one")
            seen_tasks.add(task_id)
            seen_runs.add(run_id)

        tag = f"wordstat-{run_id}"
        catalogued = connection.execute(
            "SELECT 1 FROM observation_partitions WHERE run_id=?", (run_id,)
        ).fetchone()
        if catalogued is not None:
            raise RuntimeError(f"allowlisted orphan {run_id} is already present in the registry catalog")
        if tag not in releases:
            raise RuntimeError(f"allowlisted orphan Release is missing: {tag}")

        with tempfile.TemporaryDirectory(prefix="wordstat-orphan-proof-") as directory:
            partition, metadata = download_partition(
                repo, run_id, directory, runner=runner, return_manifest=True,
            )
            uri = partition.resolve().as_uri() + "?mode=ro"
            proof_db = sqlite3.connect(uri, uri=True)
            try:
                integrity = proof_db.execute("PRAGMA integrity_check").fetchone()
                if integrity is None or integrity[0] != "ok":
                    raise RuntimeError("orphan partition SQLite integrity_check failed")
                row_count = proof_db.execute(
                    "SELECT COUNT(*) FROM keyword_observations"
                ).fetchone()
                if row_count is None:
                    raise RuntimeError("orphan partition row count is unavailable")
            except sqlite3.DatabaseError as exc:
                raise RuntimeError("orphan partition is not a readable Wordstat SQLite database") from exc
            finally:
                proof_db.close()
            if (metadata.get("schema_version") != 3
                    or type(metadata.get("schema_version")) is not int
                    or metadata.get("run_id") != run_id
                    or metadata.get("file") != partition.name
                    or Path(metadata.get("file", "")).name != metadata.get("file")
                    or metadata.get("source_sha256") != source_sha256
                    or metadata.get("region_id") != region_id
                    or metadata.get("collected_at") != collected_at
                    or metadata.get("source_file") != source_file
                    or isinstance(metadata.get("rows"), bool)
                    or not isinstance(metadata.get("rows"), int) or metadata["rows"] < 0
                    or row_count[0] != metadata.get("rows")
                    or isinstance(metadata.get("skipped_rows"), bool)
                    or not isinstance(metadata.get("skipped_rows"), int)
                    or metadata["skipped_rows"] < 0
                    or (metadata["rows"] == 0 and metadata["skipped_rows"] != 0)):
                raise RuntimeError("orphan partition Release does not match the durable task-result provenance")
        allowed_tags.append(tag)

    return verify_partition_release_inventory(
        connection, repo, releases, refs, allowed_orphan_tags=allowed_tags,
    )

def _verify_release_provenance_binding(
    connection: sqlite3.Connection, run_id: str, metadata: dict,
) -> None:
    """Bind Release v3 provenance to the restored registry's durable run intent."""
    row = connection.execute(
        "SELECT config_json FROM pipeline_runs WHERE run_id = ?", (run_id,)
    ).fetchone()
    if row is None or not isinstance(row[0], str):
        raise RuntimeError(f"durable run intent is missing for partition {run_id}")
    try:
        config = json.loads(row[0])
    except (json.JSONDecodeError, TypeError) as exc:
        raise RuntimeError(f"durable run intent is malformed for partition {run_id}") from exc
    marker = config.get("partitioned_wordstat_import") if isinstance(config, dict) else None
    if not isinstance(marker, dict):
        raise RuntimeError(f"durable partition import marker is missing for run {run_id}")
    expected = {
        "source_sha256": marker.get("source_sha256"),
        "region_id": (
            canonical_region_id(marker.get("region_id"))
            if marker.get("region_id") is not None else None
        ),
        "collected_at": marker.get("collected_at"),
        "source_file": marker.get("source_file"),
        "skipped_rows": marker.get("skipped_rows"),
        "rows": marker.get("row_count"),
    }
    mismatches = [
        key for key, value in expected.items()
        if value is None or metadata.get(key) != value
    ]
    if mismatches:
        raise RuntimeError(
            f"Release provenance differs from durable registry intent for {run_id}: "
            + ", ".join(sorted(mismatches))
        )

def restore_partition_corpus(
    connection: sqlite3.Connection,
    repo: str,
    destination: str | Path,
    runner: Callable = subprocess.run,
    *,
    downloader: Callable = download_partition,
    registry_snapshot: dict | None = None,
    allowed_orphan: dict | None = None,
    allowed_orphans: list[dict] | tuple[dict, ...] | None = None,
) -> dict:
    """Restore and atomically publish every partition in the registry catalog.

    Requires a connection to the exact restored registry snapshot and no active
    transaction. Existing destinations are accepted only if already complete
    and byte/catalog consistent; partial destinations are never repaired in
    place. Catalogued Releases use manifest schema 2 or 3; an allowlisted orphan
    must use schema v3 with complete task provenance.
    """
    if connection.in_transaction:
        raise RuntimeError("partition corpus restore requires no active registry transaction")
    if registry_snapshot is None:
        raise RuntimeError("partition corpus restore requires the verified registry snapshot context")
    snapshot_binding = verify_registry_snapshot_binding(connection, repo, registry_snapshot, runner)
    if not isinstance(repo, str) or not repo or "/" not in repo:
        raise ValueError("repo must be an owner/name repository")
    target = Path(destination)
    if target.is_symlink():
        raise RuntimeError("partition corpus destination must not be a symlink")
    target.parent.mkdir(parents=True, exist_ok=True)

    columns = {row[1] for row in connection.execute(
        "PRAGMA table_info(observation_partitions)"
    )}
    required = {
        "partition_id", "run_id", "file_name", "schema_version",
        "row_count", "sha256", "storage_locator",
    }
    allowed_optional = {"verified_at"}
    if not required.issubset(columns) or columns - required - allowed_optional:
        raise RuntimeError("registry observation_partitions schema is missing or unsupported")
    rows = connection.execute(
        """SELECT partition_id, run_id, file_name, schema_version, row_count,
                  sha256, storage_locator
           FROM observation_partitions ORDER BY run_id"""
    ).fetchall()

    def verify_existing(path: Path) -> dict:
        return {
            "catalog": verify_partition_catalog(connection, path),
            "lineage": verify_lineage_observation_index(connection),
        }

    # Central registry is authoritative; remote or inaccessible extras block restore.
    inventory_before = _verify_remote_inventory(connection, repo, runner, allowed_orphan=allowed_orphan, allowed_orphans=allowed_orphans)
    snapshot_binding = verify_registry_snapshot_binding(connection, repo, registry_snapshot, runner)

    if target.exists():
        if not target.is_dir():
            raise RuntimeError("partition corpus destination exists but is not a directory")
        existing_checks = verify_existing(target)
        existing_checks["remote_inventory_before"] = inventory_before
        existing_checks["remote_inventory_after"] = _verify_remote_inventory(connection, repo, runner, allowed_orphan=allowed_orphan, allowed_orphans=allowed_orphans)
        verify_registry_snapshot_binding(connection, repo, registry_snapshot, runner)
        existing_checks["registry_snapshot"] = snapshot_binding
        return existing_checks

    staging = Path(tempfile.mkdtemp(prefix=".wordstat-corpus-", dir=target.parent))
    try:
        for row in rows:
            partition_id, run_id, filename, schema_version, row_count, digest, locator = row
            if (not isinstance(partition_id, str) or not partition_id
                    or not isinstance(run_id, str) or not run_id
                    or not isinstance(filename, str) or not filename or Path(filename).name != filename
                    or type(schema_version) is not int or schema_version != 1
                    or isinstance(row_count, bool) or not isinstance(row_count, int) or row_count < 0
                    or not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None):
                raise RuntimeError("registry partition catalog contains invalid metadata")
            expected_tag = f"wordstat-{run_id}"
            expected_locator = f"gh://{repo}/releases/tag/{expected_tag}"
            if locator != expected_locator:
                raise RuntimeError(f"partition storage locator mismatch for run {run_id}")

            downloaded, metadata = downloader(
                repo, run_id, staging, runner=runner, return_manifest=True,
            )
            if (metadata.get("schema_version") not in {2, 3}
                    or type(metadata.get("schema_version")) is not int
                    or metadata.get("run_id") != run_id
                    or metadata.get("file") != filename
                    or metadata.get("sha256") != digest
                    or downloaded.name != filename):
                raise RuntimeError(f"remote partition manifest/catalog mismatch for run {run_id}")
            if metadata["schema_version"] == 3:
                # Release metadata must agree with the restored registry's
                # durable task/import intent before it is copied into the corpus.
                required_provenance = (
                    "source_sha256", "rows", "region_id", "collected_at",
                    "source_file", "skipped_rows",
                )
                if any(key not in metadata for key in required_provenance):
                    raise RuntimeError(f"Release provenance is incomplete for run {run_id}")
                _verify_release_provenance_binding(connection, run_id, metadata)
            adopted = adopt_run_partition_file(
                downloaded, staging, run_id,
                release_metadata=metadata if metadata["schema_version"] == 3 else None,
            )
            if (adopted.get("file") != filename
                    or adopted.get("rows") != row_count
                    or adopted.get("sha256") != digest):
                raise RuntimeError(f"restored partition metadata mismatch for run {run_id}")

        if not (staging / "manifest.json").exists():
            (staging / "manifest.json").write_text(
                json.dumps({"schema_version": 1, "partitions": []}, separators=(",", ":")) + "\n",
                encoding="utf-8",
            )
        checks = verify_existing(staging)
        # Recheck after downloads, immediately before publishing the staged corpus.
        inventory_after = _verify_remote_inventory(connection, repo, runner, allowed_orphan=allowed_orphan, allowed_orphans=allowed_orphans)
        snapshot_binding = verify_registry_snapshot_binding(connection, repo, registry_snapshot, runner)
        # No partial directory is ever visible at the destination path.
        try:
            os.replace(staging, target)
        except OSError:
            # A concurrent complete restore may have won publication. Accept
            # only if its full inventory independently passes both gates.
            if not target.is_dir() or target.is_symlink():
                raise
            winner_checks = verify_existing(target)
            winner_checks["remote_inventory_before"] = inventory_before
            winner_checks["remote_inventory_after"] = _verify_remote_inventory(connection, repo, runner, allowed_orphan=allowed_orphan, allowed_orphans=allowed_orphans)
            winner_checks["registry_snapshot"] = verify_registry_snapshot_binding(
                connection, repo, registry_snapshot, runner
            )
            shutil.rmtree(staging, ignore_errors=True)
            return winner_checks
        checks["remote_inventory_before"] = inventory_before
        checks["remote_inventory_after"] = inventory_after
        checks["registry_snapshot"] = snapshot_binding
        return checks
    finally:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)
