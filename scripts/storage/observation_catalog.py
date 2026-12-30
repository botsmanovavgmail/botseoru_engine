"""Compact registry catalog and identity index for partitioned Wordstat data.

Schema prototype only: no production migration, lineage rewrite, or payload deletion.
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from pathlib import Path

from common.config import canonical_region_id
from typing import Callable

from scripts.storage.partitioned_wordstat import (
    OBSERVATION_COLUMNS,
    _load_manifest,
    _sha256,
    _verify_partition_directory_inventory,
)
from typing import Iterable

CATALOG_SCHEMA = """
CREATE TABLE IF NOT EXISTS observation_partitions (
    partition_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL UNIQUE,
    file_name TEXT NOT NULL UNIQUE,
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    row_count INTEGER NOT NULL CHECK (row_count >= 0),
    sha256 TEXT NOT NULL CHECK (length(sha256) = 64),
    storage_locator TEXT NOT NULL,
    verified_at TEXT NOT NULL,
    UNIQUE (partition_id, run_id)
);
CREATE TABLE IF NOT EXISTS observation_index (
    observation_id TEXT PRIMARY KEY,
    keyword_id TEXT,
    region_id TEXT,
    run_id TEXT NOT NULL,
    partition_id TEXT NOT NULL,
    FOREIGN KEY (partition_id, run_id)
        REFERENCES observation_partitions(partition_id, run_id)
        ON UPDATE RESTRICT ON DELETE RESTRICT
);
CREATE INDEX IF NOT EXISTS idx_observation_index_partition ON observation_index(partition_id);
CREATE INDEX IF NOT EXISTS idx_observation_index_run ON observation_index(run_id);
"""

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def ensure_catalog_schema(connection: sqlite3.Connection) -> None:
    connection.execute("PRAGMA foreign_keys = ON")
    connection.executescript(CATALOG_SCHEMA)
    # Additive compatibility migration: old catalogs retain their rows while
    # gaining nullable provenance columns. New registrations require values.
    columns = {row[1] for row in connection.execute("PRAGMA table_info(observation_index)")}
    if "keyword_id" not in columns:
        connection.execute("ALTER TABLE observation_index ADD COLUMN keyword_id TEXT")
    if "region_id" not in columns:
        connection.execute("ALTER TABLE observation_index ADD COLUMN region_id TEXT")


def register_partition(
    connection: sqlite3.Connection, *, partition_id: str, run_id: str,
    file_name: str, schema_version: int, row_count: int, sha256: str,
    storage_locator: str, verified_at: str,
    observation_records: Iterable[tuple[str, str, str]] | None = None,
    observation_ids: Iterable[str] | None = None,
) -> str:
    """Atomically register immutable metadata and observation provenance.

    observation_records contains (observation_id, keyword_id, region_id).
    observation_ids remains accepted only for legacy callers; such rows have
    NULL provenance and cannot support payload-free lineage replay.
    """
    if observation_records is not None and observation_ids is not None:
        raise ValueError("provide observation_records or observation_ids, not both")
    records = list(observation_records) if observation_records is not None else [
        (value, None, None) for value in (observation_ids or [])
    ]
    ids = [row[0] for row in records]
    required = (partition_id, run_id, file_name, storage_locator, verified_at)
    if any(not isinstance(value, str) or not value.strip() for value in required):
        raise ValueError("partition metadata fields must be non-empty strings")
    if file_name != file_name.split("/")[-1] or "\\" in file_name or file_name in {".", ".."}:
        raise ValueError("file_name must be a plain filename")
    if type(schema_version) is not int or schema_version < 1:
        raise ValueError("schema_version must be a positive integer")
    if type(row_count) is not int or row_count < 0:
        raise ValueError("row_count must be a non-negative integer")
    if not isinstance(sha256, str) or not _SHA256_RE.fullmatch(sha256):
        raise ValueError("sha256 must be 64 lowercase hexadecimal characters")
    if len(ids) != row_count:
        raise ValueError(f"manifest row_count mismatch: {row_count} != {len(ids)}")
    if any(not isinstance(value, str) or not value.strip() for value in ids):
        raise ValueError("observation IDs must be non-empty strings")
    for record in records:
        if len(record) != 3 or not isinstance(record[1], str) or not record[1].strip() \
                or not isinstance(record[2], str) or not record[2].strip():
            if observation_records is not None:
                raise ValueError("observation provenance requires non-empty keyword_id and region_id")
    if len(set(ids)) != len(ids):
        raise ValueError("duplicate observation IDs in partition registration")

    metadata = (partition_id, run_id, file_name, schema_version, row_count,
                sha256, storage_locator, verified_at)
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("SAVEPOINT register_wordstat_partition")
    try:
        existing = connection.execute(
            """SELECT partition_id, run_id, file_name, schema_version, row_count,
                      sha256, storage_locator, verified_at
               FROM observation_partitions WHERE partition_id = ? OR run_id = ?""",
            (partition_id, run_id),
        ).fetchone()
        if existing is not None:
            if tuple(existing) != metadata:
                raise ValueError("partition is already registered with different metadata")
            existing_records = [tuple(row) for row in connection.execute(
                """SELECT observation_id, keyword_id, region_id FROM observation_index
                   WHERE partition_id = ? ORDER BY observation_id""", (partition_id,)
            )]
            expected_records = sorted(records, key=lambda row: row[0])
            if [row[0] for row in existing_records] != [row[0] for row in expected_records]:
                raise ValueError("partition is already registered with different observation IDs")
            if existing_records != expected_records:
                # A verified reconciliation may backfill a pre-upgrade index
                # only when every old provenance field is absent. Partial or
                # conflicting provenance is corruption, not a migration case.
                if not all(row[1] is None and row[2] is None for row in existing_records):
                    raise ValueError("partition is already registered with different observation provenance")
                if any(record[1] is None or record[2] is None for record in expected_records):
                    raise ValueError("cannot backfill compact index without complete provenance")
                connection.executemany(
                    """UPDATE observation_index SET keyword_id=?, region_id=?
                       WHERE observation_id=? AND partition_id=?""",
                    [(keyword_id, region_id, obs_id, partition_id)
                     for obs_id, keyword_id, region_id in expected_records],
                )
            connection.execute("RELEASE SAVEPOINT register_wordstat_partition")
            return "already_registered"

        connection.execute(
            """INSERT INTO observation_partitions(
                   partition_id, run_id, file_name, schema_version, row_count,
                   sha256, storage_locator, verified_at
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""", metadata)
        connection.executemany(
            """INSERT INTO observation_index(
                   observation_id, keyword_id, region_id, run_id, partition_id
               ) VALUES (?, ?, ?, ?, ?)""",
            [(obs_id, keyword_id, region_id, run_id, partition_id)
             for obs_id, keyword_id, region_id in records],
        )
        count = connection.execute(
            "SELECT COUNT(*) FROM observation_index WHERE partition_id = ?", (partition_id,)
        ).fetchone()[0]
        if count != row_count:
            raise ValueError(f"registered index count mismatch: {count} != {row_count}")
        connection.execute("RELEASE SAVEPOINT register_wordstat_partition")
        return "registered"
    except Exception:
        connection.execute("ROLLBACK TO SAVEPOINT register_wordstat_partition")
        connection.execute("RELEASE SAVEPOINT register_wordstat_partition")
        raise


def register_streaming_partition_catalog(
    connection: sqlite3.Connection,
    partition_dir: str | Path,
    metadata: dict,
    *,
    storage_locator: str,
    release_manifest: dict,
    verified_at: str,
) -> str:
    """Register a locally/remote-verified streaming partition in the compact catalog.

    This writes only partition metadata and observation identity/provenance rows;
    it never copies payload values into the central registry. The caller owns
    the surrounding transaction and run finalization.
    """
    required = {
        "run_id", "file", "rows", "sha256", "schema_version",
        "source_sha256", "region_id", "collected_at", "source_file", "skipped_rows",
    }
    if not isinstance(metadata, dict) or not required.issubset(metadata):
        raise ValueError("streaming partition catalog metadata is incomplete")
    if type(metadata["schema_version"]) is not int or metadata["schema_version"] != 1:
        raise ValueError("unsupported streaming partition schema version")
    run_id = metadata.get("run_id")
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("run_id must be a non-empty string")
    if not isinstance(storage_locator, str):
        raise ValueError("storage_locator must identify the exact run Release")
    locator_parts = storage_locator.split("/")
    if (len(locator_parts) != 7 or locator_parts[0] != "gh:"
            or locator_parts[1] != "" or not locator_parts[2] or not locator_parts[3]
            or locator_parts[4:6] != ["releases", "tag"]
            or locator_parts[6] != f"wordstat-{run_id}"):
        raise ValueError("storage_locator must identify the exact run Release")
    if not isinstance(release_manifest, dict):
        raise ValueError("a verified Release manifest v3 is required")
    release_identity = {
        "schema_version": 3,
        "run_id": metadata["run_id"],
        "file": metadata["file"],
        "sha256": metadata["sha256"],
        "source_sha256": metadata["source_sha256"],
        "rows": metadata["rows"],
        "region_id": metadata["region_id"],
        "collected_at": metadata["collected_at"],
        "source_file": metadata["source_file"],
        "skipped_rows": metadata["skipped_rows"],
    }
    if any(release_manifest.get(key) != value for key, value in release_identity.items()):
        raise RuntimeError("verified Release manifest differs from streaming partition metadata")
    if not isinstance(verified_at, str) or not verified_at.strip():
        raise ValueError("verified_at must be a non-empty string")

    run = connection.execute(
        "SELECT status, config_json FROM pipeline_runs WHERE run_id = ?",
        (metadata["run_id"],),
    ).fetchone()
    if run is None or run[0] != "running" or not isinstance(run[1], str):
        raise RuntimeError("streaming partition requires a durable running pipeline intent")
    try:
        config = json.loads(run[1])
    except (json.JSONDecodeError, TypeError) as exc:
        raise RuntimeError("durable pipeline intent is malformed") from exc
    marker = config.get("partitioned_wordstat_import") if isinstance(config, dict) else None
    if not isinstance(marker, dict):
        raise RuntimeError("durable partition import marker is missing")
    expected = {
        "source_sha256": marker.get("source_sha256"),
        "region_id": canonical_region_id(marker.get("region_id")),
        "collected_at": marker.get("collected_at"),
        "source_file": marker.get("source_file"),
        "skipped_rows": marker.get("skipped_rows"),
        "rows": marker.get("row_count"),
    }
    if any(value is None or metadata.get(key) != value for key, value in expected.items()):
        raise RuntimeError("streaming partition metadata differs from durable run intent")

    root = Path(partition_dir)
    manifest = _load_manifest(root / "manifest.json")
    entries = [item for item in manifest["partitions"] if item["run_id"] == metadata["run_id"]]
    if len(entries) != 1:
        raise RuntimeError("streaming run is missing or duplicated in the local partition manifest")
    entry = entries[0]
    if any(entry.get(key) != metadata.get(key) for key in required):
        raise RuntimeError("local manifest entry differs from streaming partition metadata")
    path = root / metadata["file"]
    if path.is_symlink() or not path.is_file() or _sha256(path) != metadata["sha256"]:
        raise RuntimeError("streaming partition is missing, unsafe, or has a different digest")

    source = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        integrity = source.execute("PRAGMA integrity_check").fetchone()
        if integrity is None or integrity[0] != "ok":
            raise RuntimeError("streaming partition failed SQLite integrity_check")
        rows = source.execute(
            """SELECT observation_id, keyword_id, region_id, run_id
               FROM keyword_observations ORDER BY observation_id"""
        ).fetchall()
        stats = source.execute(
            """SELECT COUNT(*), COUNT(DISTINCT region_id), MIN(region_id),
                      COUNT(DISTINCT collected_at), MIN(collected_at),
                      COUNT(DISTINCT source_file), MIN(source_file)
               FROM keyword_observations"""
        ).fetchone()
    finally:
        source.close()
    if len(rows) != metadata["rows"] or any(row[3] != metadata["run_id"] for row in rows):
        raise RuntimeError("streaming partition row identity/count mismatch")
    if rows and (
        stats[1] != 1 or str(stats[2]) != metadata["region_id"]
        or stats[3] != 1 or stats[4] != metadata["collected_at"]
        or stats[5] != 1 or stats[6] != metadata["source_file"]
    ):
        raise RuntimeError("streaming partition provenance differs from metadata")
    records = [(row[0], row[1], str(row[2])) for row in rows]
    partition_id = "wordstat-" + hashlib.sha256(
        metadata["run_id"].encode("utf-8")
    ).hexdigest()[:20]
    return register_partition(
        connection,
        partition_id=partition_id,
        run_id=metadata["run_id"],
        file_name=metadata["file"],
        schema_version=metadata["schema_version"],
        row_count=metadata["rows"],
        sha256=metadata["sha256"],
        storage_locator=storage_locator,
        verified_at=verified_at,
        observation_records=records,
    )


def reconcile_partition_catalog(
    connection: sqlite3.Connection,
    partition_dir: str | Path,
    *,
    storage_locator_for: Callable[[dict], str],
    verified_at: str,
) -> list[tuple[str, str]]:
    """Verify manifest-backed partition files and idempotently register their identities.

    This is an explicit reconciliation primitive: callers choose when to run it
    and provide the durable storage locator for each manifest entry. Each
    partition registration is atomic; a later failure leaves earlier verified
    registrations intact and safe to retry.
    """
    if not callable(storage_locator_for):
        raise ValueError("storage_locator_for must be callable")
    if not isinstance(verified_at, str) or not verified_at.strip():
        raise ValueError("verified_at must be a non-empty string")

    root = Path(partition_dir)
    manifest = _load_manifest(root / "manifest.json")
    results: list[tuple[str, str]] = []
    expected_columns = set(OBSERVATION_COLUMNS)

    for entry in manifest["partitions"]:
        path = root / entry["file"]
        if not path.is_file():
            raise FileNotFoundError(f"Partition file is missing: {path}")
        digest = _sha256(path)
        if digest != entry["sha256"]:
            raise RuntimeError(f"Partition checksum mismatch: {path}")

        uri = str(path.resolve().as_uri()) + "?mode=ro"
        source = sqlite3.connect(uri, uri=True)
        try:
            integrity = source.execute("PRAGMA integrity_check").fetchone()
            if integrity is None or integrity[0] != "ok":
                detail = integrity[0] if integrity else "no result"
                raise RuntimeError(f"Partition integrity_check failed for {path}: {detail}")
            columns = {
                row[1] for row in source.execute(
                    "PRAGMA table_info(keyword_observations)"
                )
            }
            if columns != expected_columns:
                raise RuntimeError(f"Partition schema mismatch: {path}")
            rows = source.execute(
                "SELECT observation_id, keyword_id, region_id, run_id "
                "FROM keyword_observations ORDER BY observation_id"
            ).fetchall()
            provenance_stats = source.execute(
                """SELECT COUNT(*), COUNT(DISTINCT region_id), MIN(region_id),
                          COUNT(DISTINCT collected_at), MIN(collected_at),
                          COUNT(DISTINCT source_file), MIN(source_file)
                   FROM keyword_observations"""
            ).fetchone()
        finally:
            source.close()

        provenance_version = (
            entry.get("provenance_version", 2)
            if manifest["schema_version"] == 3 else manifest["schema_version"]
        )
        if provenance_version == 2 and rows:
            if (provenance_stats[1] != 1
                    or str(provenance_stats[2]) != entry["region_id"]
                    or provenance_stats[3] != 1
                    or provenance_stats[4] != entry["collected_at"]
                    or provenance_stats[5] != 1
                    or provenance_stats[6] != entry["source_file"]):
                raise RuntimeError(f"partition provenance differs from manifest for {path}")
        if len(rows) != entry["rows"]:
            raise RuntimeError(
                f"Partition row count mismatch for {path}: {len(rows)} != {entry['rows']}"
            )
        if any(row[3] != entry["run_id"] for row in rows):
            raise RuntimeError(f"Partition contains observations for another run: {path}")

        observation_records = [(row[0], row[1], str(row[2])) for row in rows]
        if any(not isinstance(row[0], str) or not row[0].strip()
               or not isinstance(row[1], str) or not row[1].strip()
               or not isinstance(row[2], str) or not row[2].strip()
               for row in observation_records):
            raise RuntimeError(f"Partition contains invalid observation provenance: {path}")
        locator = storage_locator_for(dict(entry))
        partition_id = "wordstat-" + hashlib.sha256(
            entry["run_id"].encode("utf-8")
        ).hexdigest()[:20]
        # verified_at records the first successful verification. Re-running
        # reconciliation must not turn a harmless timestamp change into a
        # metadata conflict; all durable identity fields still match exactly.
        existing = connection.execute(
            """SELECT partition_id, run_id, file_name, schema_version, row_count,
                      sha256, storage_locator, verified_at
               FROM observation_partitions WHERE partition_id = ? OR run_id = ?""",
            (partition_id, entry["run_id"]),
        ).fetchone()
        effective_verified_at = verified_at
        if existing is not None:
            expected_identity = (
                partition_id, entry["run_id"], entry["file"],
                entry["schema_version"], entry["rows"], digest, locator,
            )
            if tuple(existing[:7]) != expected_identity:
                raise ValueError("partition is already registered with different metadata")
            effective_verified_at = existing[7]
        status = register_partition(
            connection,
            partition_id=partition_id,
            run_id=entry["run_id"],
            file_name=entry["file"],
            schema_version=entry["schema_version"],
            row_count=entry["rows"],
            sha256=digest,
            storage_locator=locator,
            verified_at=effective_verified_at,
            observation_records=observation_records,
        )
        results.append((entry["run_id"], status))
    return results



def verify_partition_catalog(
    connection: sqlite3.Connection,
    partition_dir: str | Path,
) -> dict:
    """Verify exact parity between a complete local partition set and its registry catalog.

    The supplied directory is treated as the complete partition corpus, not a
    partial cache. Manifest runs, catalog partitions, and observation identity
    rows must match exactly. No catalog rows are repaired or inserted.
    """
    if connection.in_transaction:
        raise RuntimeError(
            "Partition catalog verification requires a connection with no active transaction"
        )

    root = Path(partition_dir)
    manifest_path = root / "manifest.json"
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError("partition directory is missing, symlinked, or not a directory")
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise RuntimeError("partition manifest is missing or unsafe")
    manifest = _load_manifest(manifest_path)
    _verify_partition_directory_inventory(root, manifest)

    manifest_entries = manifest["partitions"]
    manifest_by_run = {entry["run_id"]: entry for entry in manifest_entries}
    catalog_rows = connection.execute(
        """SELECT partition_id, run_id, file_name, schema_version, row_count,
                  sha256, storage_locator
           FROM observation_partitions ORDER BY run_id"""
    ).fetchall()
    catalog_by_run = {row[1]: row for row in catalog_rows}

    if len(catalog_by_run) != len(catalog_rows):
        raise RuntimeError("registry catalog contains duplicate run identities")
    if set(catalog_by_run) != set(manifest_by_run):
        missing = sorted(set(manifest_by_run) - set(catalog_by_run))
        extra = sorted(set(catalog_by_run) - set(manifest_by_run))
        raise RuntimeError(
            "partition manifest/catalog run inventory mismatch"
            + (f"; missing_catalog={missing[:10]}" if missing else "")
            + (f"; extra_catalog={extra[:10]}" if extra else "")
        )

    expected_columns = set(OBSERVATION_COLUMNS)
    total_observations = 0
    for run_id in sorted(manifest_by_run):
        entry = manifest_by_run[run_id]
        catalog = catalog_by_run[run_id]
        partition_id = catalog[0]
        expected_metadata = (
            run_id, entry["file"], entry["schema_version"],
            entry["rows"], entry["sha256"],
        )
        actual_metadata = (catalog[1], catalog[2], catalog[3], catalog[4], catalog[5])
        if actual_metadata != expected_metadata:
            raise RuntimeError(
                f"partition registry metadata mismatch for run {run_id}"
            )
        if not isinstance(catalog[6], str) or not catalog[6].strip():
            raise RuntimeError(f"partition storage locator is missing for run {run_id}")

        path = root / entry["file"]
        if _sha256(path) != entry["sha256"]:
            raise RuntimeError(f"partition checksum mismatch: {path}")
        uri = path.resolve().as_uri() + "?mode=ro"
        source = sqlite3.connect(uri, uri=True)
        try:
            integrity = source.execute("PRAGMA integrity_check").fetchone()
            if integrity is None or integrity[0] != "ok":
                detail = integrity[0] if integrity else "no result"
                raise RuntimeError(
                    f"partition integrity_check failed for {path}: {detail}"
                )
            columns = {
                row[1] for row in source.execute(
                    "PRAGMA table_info(keyword_observations)"
                )
            }
            if columns != expected_columns:
                raise RuntimeError(f"partition schema mismatch: {path}")
            source_rows = source.execute(
                """SELECT observation_id, keyword_id, region_id, run_id
                   FROM keyword_observations ORDER BY observation_id"""
            ).fetchall()
            provenance_stats = source.execute(
                """SELECT COUNT(*), COUNT(DISTINCT region_id), MIN(region_id),
                          COUNT(DISTINCT collected_at), MIN(collected_at),
                          COUNT(DISTINCT source_file), MIN(source_file)
                   FROM keyword_observations"""
            ).fetchone()
        finally:
            source.close()

        provenance_version = (
            entry.get("provenance_version", 2)
            if manifest["schema_version"] == 3 else manifest["schema_version"]
        )
        if provenance_version == 2 and source_rows:
            if (provenance_stats[1] != 1
                    or str(provenance_stats[2]) != entry["region_id"]
                    or provenance_stats[3] != 1
                    or provenance_stats[4] != entry["collected_at"]
                    or provenance_stats[5] != 1
                    or provenance_stats[6] != entry["source_file"]):
                raise RuntimeError(f"partition provenance differs from manifest for {path}")
        if len(source_rows) != entry["rows"]:
            raise RuntimeError(f"partition row count mismatch for run {run_id}")
        if any(row[3] != run_id for row in source_rows):
            raise RuntimeError(f"partition contains foreign run rows for {run_id}")
        if any(
            not isinstance(row[0], str) or not row[0].strip()
            or not isinstance(row[1], str) or not row[1].strip()
            or not isinstance(row[2], str) or not str(row[2]).strip()
            for row in source_rows
        ):
            raise RuntimeError(f"partition contains invalid observation provenance for {run_id}")

        index_rows = connection.execute(
            """SELECT observation_id, keyword_id, region_id, run_id, partition_id
               FROM observation_index WHERE partition_id=?
               ORDER BY observation_id""",
            (partition_id,),
        ).fetchall()
        expected_index = [
            (row[0], row[1], str(row[2]), row[3], partition_id)
            for row in source_rows
        ]
        if [tuple(row) for row in index_rows] != expected_index:
            raise RuntimeError(
                f"observation identity index differs from partition contents for run {run_id}"
            )
        total_observations += len(source_rows)

    indexed_partition_ids = {
        row[0] for row in connection.execute(
            "SELECT DISTINCT partition_id FROM observation_index"
        ).fetchall()
    }
    catalog_partition_ids = {row[0] for row in catalog_rows}
    if indexed_partition_ids != catalog_partition_ids:
        raise RuntimeError("observation index contains orphan or missing partition references")

    return {
        "partitions_checked": len(manifest_entries),
        "observations_checked": total_observations,
        "catalog_partitions_checked": len(catalog_rows),
        "manifest_catalog_run_mismatches": 0,
        "observation_provenance_mismatches": 0,
    }


def verify_lineage_observation_index(connection: sqlite3.Connection) -> dict:
    """Verify every non-NULL lineage source against compact identity and task context.

    This is a read-only gate. It checks observation ID, parent keyword,
    task region, and source run where supplied; merely satisfying the FK is
    not sufficient to establish correct lineage provenance.
    """
    required = connection.execute(
        """SELECT l.task_id, l.parent_keyword_id, l.source_observation_id,
                  l.source_run_id, t.region_id
           FROM semantic_expansion_lineage l
           JOIN semantic_expansion_tasks t ON t.task_id=l.task_id
           WHERE l.source_observation_id IS NOT NULL
           ORDER BY l.task_id, l.source_observation_id"""
    ).fetchall()

    missing = []
    mismatched = []
    for row in required:
        indexed = connection.execute(
            """SELECT keyword_id, region_id, run_id, partition_id
               FROM observation_index WHERE observation_id=?""",
            (row[2],),
        ).fetchone()
        if indexed is None:
            missing.append((row[0], row[2]))
            continue
        if (
            indexed[0] != row[1]
            or str(indexed[1]) != str(row[4])
            or (row[3] is not None and indexed[2] != row[3])
            or not indexed[3]
        ):
            mismatched.append((row[0], row[2]))

    if missing or mismatched:
        raise RuntimeError(
            "Lineage compact-index verification failed: "
            f"missing={len(missing)}, provenance_mismatches={len(mismatched)}; "
            f"missing_examples={missing[:5]}, mismatch_examples={mismatched[:5]}"
        )

    return {
        "lineage_rows_checked": len(required),
        "distinct_observations_checked": len({row[2] for row in required}),
        "missing_observations": 0,
        "provenance_mismatches": 0,
    }


def backfill_lineage_observation_index(
    connection: sqlite3.Connection,
    partition_dir: str | Path,
    *,
    storage_locator_for: Callable[[dict], str],
    verified_at: str,
) -> dict:
    """Backfill compact identities from already restored, verified partitions.

    The caller is responsible for restoring each Release asset using the
    strict remote partition restore path before invoking this function.
    Local reconciliation independently verifies manifest digest, SQLite
    integrity, schema, run identity, row count, and complete provenance.
    Registrations are idempotent and individually atomic; if a later
    partition fails, earlier verified registrations remain safe to retry.
    """
    if connection.in_transaction:
        raise RuntimeError(
            "Lineage observation backfill requires a connection with no active transaction"
        )

    required_runs = {
        row[0] for row in connection.execute(
            """SELECT DISTINCT source_run_id
               FROM semantic_expansion_lineage
               WHERE source_observation_id IS NOT NULL
                 AND source_run_id IS NOT NULL"""
        )
    }
    manifest_path = Path(partition_dir) / "manifest.json"
    manifest = _load_manifest(manifest_path)
    available_runs = {entry["run_id"] for entry in manifest["partitions"]}
    missing_runs = sorted(required_runs - available_runs)
    if missing_runs:
        raise RuntimeError(
            "Verified partition set is incomplete for lineage backfill; "
            f"missing source runs: {missing_runs[:20]}"
        )

    registrations = reconcile_partition_catalog(
        connection,
        partition_dir,
        storage_locator_for=storage_locator_for,
        verified_at=verified_at,
    )
    coverage = verify_lineage_observation_index(connection)
    return {
        "required_source_runs": len(required_runs),
        "partitions_registered_or_verified": len(registrations),
        "lineage_rows_checked": coverage["lineage_rows_checked"],
        "distinct_observations_checked": coverage["distinct_observations_checked"],
        "missing_observations": 0,
        "provenance_mismatches": 0,
    }
