"""Concrete SQLite backend for the partitioned Wordstat import coordinator.

The prepare phase is deliberately separate from finalization: imported rows and
their source digest are committed while pipeline_runs.status remains "running".
A run becomes "succeeded" only after its immutable partition and catalog index
have been independently verified.
"""
from __future__ import annotations

import csv
from contextlib import contextmanager
import hashlib
import json
import sqlite3
import subprocess
import uuid
from pathlib import Path
from typing import Any, Callable

from common.database import connect, initialize_database
from scripts.importers.wordstat_importer import (
    NAMESPACE,
    keyword_id_for,
    normalize_query,
    now_utc,
    parse_count,
)
from scripts.storage.observation_catalog import (
    ensure_catalog_schema,
    register_partition,
)
from scripts.storage.github_release_store import (
    download_partition as download_release_partition,
    partition_release_exists,
    upload_partition as upload_release_partition,
)
from scripts.storage.partitioned_wordstat import (
    adopt_run_partition_file,
    export_run_partition,
)

_IMPORT_MARKER = "partitioned_wordstat_import"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _parse_csv(csv_path: Path, run_id: str, region_id: str) -> tuple[list[dict[str, Any]], int]:
    records: list[dict[str, Any]] = []
    skipped = 0
    required = {
        "Базовый запрос",
        "Поисковая фраза",
        "Количество показов (в месяц)",
    }
    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=";")
        if not reader.fieldnames or not required.issubset(set(reader.fieldnames)):
            raise ValueError(
                "CSV headers do not match the Wordstat export format. "
                f"Expected: {', '.join(sorted(required))}"
            )
        for row_number, row in enumerate(reader, start=2):
            base_phrase = " ".join((row.get("Базовый запрос") or "").split())
            query = " ".join((row.get("Поисковая фраза") or "").split())
            if not base_phrase or not query:
                skipped += 1
                continue
            try:
                impressions = parse_count(row.get("Количество показов (в месяц)", ""))
            except ValueError:
                skipped += 1
                continue
            normalized = normalize_query(query)
            keyword_id = keyword_id_for(normalized)
            observation_id = str(uuid.uuid5(
                NAMESPACE,
                f"{run_id}|{base_phrase.casefold()}|{normalized}|{region_id}",
            ))
            records.append({
                "observation_id": observation_id,
                "keyword_id": keyword_id,
                "normalized_query": normalized,
                "display_query": query,
                "base_phrase": base_phrase,
                "region_id": str(region_id),
                "impressions": impressions,
                "source_row": row_number,
            })
    # Duplicate identities are safe only when their semantic values agree.
    # Preserve the first source row for exact duplicates, but never silently
    # discard a conflicting impressions/base/region value: that would make
    # the partitioned path disagree with the legacy importer's fail-closed
    # duplicate validation and could permanently publish truncated data.
    unique_records: list[dict[str, Any]] = []
    seen_by_id: dict[str, dict[str, Any]] = {}
    for record in records:
        previous = seen_by_id.get(record["observation_id"])
        if previous is not None:
            identity_fields = (
                "keyword_id", "normalized_query", "region_id", "impressions",
            )
            if (
                any(previous[field] != record[field] for field in identity_fields)
                or previous["base_phrase"].casefold() != record["base_phrase"].casefold()
            ):
                raise ValueError(
                    "CSV contains conflicting values for one observation identity: "
                    f'{record["observation_id"]}'
                )
            continue
        seen_by_id[record["observation_id"]] = record
        unique_records.append(record)
    return unique_records, skipped


def prepare_registry_import(
    csv_path: str | Path,
    db_path: str | Path,
    region_id: str,
    run_id: str,
    *,
    allow_empty: bool = False,
) -> dict[str, Any]:
    """Import CSV rows once, recording source identity, but leave run running.

    Exact retries verify the existing rows and preserve their original
    collected_at/source_file values. A succeeded legacy run or a different
    source digest is rejected rather than silently treated as complete.
    """
    source = Path(csv_path)
    if not source.is_file():
        raise FileNotFoundError(source)
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("run_id must be a non-empty string")
    if not isinstance(region_id, str) or not region_id.strip():
        raise ValueError("region_id must be a non-empty string")

    initialize_database(db_path)
    source_digest = _sha256(source)
    records, skipped = _parse_csv(source, run_id, region_id)
    if not records and (not allow_empty or skipped > 0):
        raise ValueError("CSV contains no valid Wordstat observations")

    timestamp = now_utc()
    source_path = str(source)
    marker = {
        "source_sha256": source_digest,
        "region_id": str(region_id),
        "row_count": len(records),
        "skipped_rows": skipped,
        "source_file": source_path,
        "collected_at": timestamp,
    }

    with connect(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        existing = connection.execute(
            "SELECT stage, status, config_json FROM pipeline_runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()

        if existing is None:
            config = {"source": "csv_import", _IMPORT_MARKER: marker}
            connection.execute(
                """INSERT INTO pipeline_runs(
                       run_id, stage, status, started_at, config_json
                   ) VALUES (?, 'wordstat_collection', 'running', ?, ?)""",
                (run_id, timestamp, json.dumps(config, sort_keys=True, separators=(",", ":"))),
            )
            for row in records:
                connection.execute(
                    """INSERT OR IGNORE INTO keywords(
                           keyword_id, normalized_query, display_query,
                           first_seen_at, created_at
                       ) VALUES (?, ?, ?, ?, ?)""",
                    (row["keyword_id"], row["normalized_query"], row["display_query"],
                     timestamp, timestamp),
                )
                keyword = connection.execute(
                    "SELECT normalized_query FROM keywords WHERE keyword_id = ?",
                    (row["keyword_id"],),
                ).fetchone()
                if keyword is None or keyword["normalized_query"] != row["normalized_query"]:
                    raise RuntimeError("keyword identity conflict during CSV import")
                connection.execute(
                    """INSERT INTO keyword_observations(
                           observation_id, keyword_id, run_id, base_phrase,
                           region_id, impressions, collected_at, source_file, source_row
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (row["observation_id"], row["keyword_id"], run_id,
                     row["base_phrase"], row["region_id"], row["impressions"],
                     timestamp, source_path, row["source_row"]),
                )
            action = "imported"
        else:
            if existing["stage"] != "wordstat_collection":
                raise RuntimeError("run_id already belongs to a different pipeline stage")
            if existing["status"] not in {"running", "succeeded"}:
                raise RuntimeError(
                    "run_id is not a resumable partitioned import; refusing implicit resume"
                )
            try:
                config = json.loads(existing["config_json"] or "{}")
            except (TypeError, json.JSONDecodeError) as exc:
                raise RuntimeError("existing run config_json is invalid") from exc
            prior = config.get(_IMPORT_MARKER)
            if not isinstance(prior, dict) or prior.get("source_sha256") != source_digest:
                raise RuntimeError("run_id is already bound to a different or unknown CSV source")
            if prior.get("region_id") != str(region_id) or prior.get("row_count") != len(records):
                raise RuntimeError("retry CSV metadata differs from the prepared import")
            for record in records:
                keyword = connection.execute(
                    "SELECT normalized_query FROM keywords WHERE keyword_id = ?",
                    (record["keyword_id"],),
                ).fetchone()
                if keyword is None or keyword["normalized_query"] != record["normalized_query"]:
                    raise RuntimeError("existing keyword identity differs from source CSV")
            existing_rows = connection.execute(
                """SELECT observation_id, keyword_id, base_phrase, region_id,
                          impressions, source_row
                   FROM keyword_observations WHERE run_id = ?
                   ORDER BY observation_id""",
                (run_id,),
            ).fetchall()
            expected_rows = sorted(records, key=lambda row: row["observation_id"])
            actual = [tuple(row) for row in existing_rows]
            expected = [(
                row["observation_id"], row["keyword_id"], row["base_phrase"],
                row["region_id"], row["impressions"], row["source_row"],
            ) for row in expected_rows]
            if actual != expected:
                raise RuntimeError("existing observations do not exactly match the source CSV")
            original_timestamp = prior.get("collected_at")
            original_source_file = prior.get("source_file")
            if (not isinstance(original_timestamp, str) or not original_timestamp
                    or not isinstance(original_source_file, str) or not original_source_file):
                raise RuntimeError("existing import marker lacks original observation provenance")
            provenance = connection.execute(
                """SELECT COUNT(*) FROM keyword_observations
                   WHERE run_id = ? AND (collected_at != ? OR source_file != ?)""",
                (run_id, original_timestamp, original_source_file),
            ).fetchone()[0]
            if provenance:
                raise RuntimeError(
                    "existing observation timestamps or source_file differ from the original import"
                )
            action = (
                "verified_existing_succeeded"
                if existing["status"] == "succeeded"
                else "verified_existing"
            )

        count = connection.execute(
            "SELECT COUNT(*) FROM keyword_observations WHERE run_id = ?", (run_id,)
        ).fetchone()[0]
        if count != len(records):
            raise RuntimeError(f"prepared observation count mismatch: {count} != {len(records)}")
        connection.commit()

    return {
        "run_id": run_id,
        "source_sha256": source_digest,
        "rows": len(records),
        "skipped_rows": skipped,
        "status": "succeeded" if action == "verified_existing_succeeded" else "running",
        "action": action,
    }



def adopt_published_partition(
    csv_path: str | Path,
    db_path: str | Path,
    region_id: str,
    run_id: str,
    partition_path: str | Path,
) -> dict[str, Any] | None:
    """Rebuild a rolled-back registry from an already-published verified partition.

    The remote partition is authoritative for original row provenance. Adoption
    is allowed only when its semantic rows exactly match the durable CSV and
    every row carries one unambiguous original timestamp/source path.
    """
    source = Path(csv_path)
    partition = Path(partition_path)
    if not source.is_file() or not partition.is_file() or partition.is_symlink():
        raise FileNotFoundError("CSV or verified remote partition is missing")
    source_digest = _sha256(source)
    records, skipped = _parse_csv(source, run_id, region_id)
    if not records:
        raise RuntimeError(
            "Cannot adopt an empty partition: original collected_at/source_file provenance is unavailable"
        )

    uri = f"{partition.resolve().as_uri()}?mode=ro"
    remote = sqlite3.connect(uri, uri=True)
    try:
        integrity = remote.execute("PRAGMA integrity_check").fetchone()
        if integrity is None or integrity[0] != "ok":
            raise RuntimeError("Published partition failed SQLite integrity_check")
        columns = {
            row[1] for row in remote.execute("PRAGMA table_info(keyword_observations)")
        }
        expected_columns = {
            "observation_id", "keyword_id", "run_id", "base_phrase", "region_id",
            "impressions", "collected_at", "source_file", "source_row",
        }
        if columns != expected_columns:
            raise RuntimeError("Published partition schema is not supported for adoption")
        rows = remote.execute(
            """SELECT observation_id, keyword_id, run_id, base_phrase, region_id,
                      impressions, collected_at, source_file, source_row
               FROM keyword_observations ORDER BY observation_id"""
        ).fetchall()
    finally:
        remote.close()

    expected = []
    for row in records:
        expected.append((
            row["observation_id"], row["keyword_id"], run_id,
            row["base_phrase"], str(region_id), row["impressions"], row["source_row"],
        ))
    actual = [
        (row[0], row[1], row[2], row[3], row[4], row[5], row[8])
        for row in rows
    ]
    if actual != sorted(expected, key=lambda item: item[0]):
        raise RuntimeError("Published partition observations do not exactly match durable CSV")
    if len(rows) != len(records):
        raise RuntimeError("Published partition row count differs from durable CSV")
    timestamps = {row[6] for row in rows}
    source_files = {row[7] for row in rows}
    if (len(timestamps) != 1 or not isinstance(next(iter(timestamps)), str)
            or not next(iter(timestamps)).strip()
            or len(source_files) != 1 or not isinstance(next(iter(source_files)), str)
            or not next(iter(source_files)).strip()):
        raise RuntimeError("Published partition lacks consistent original provenance")
    original_timestamp = next(iter(timestamps))
    original_source_file = next(iter(source_files))

    initialize_database(db_path)
    with connect(db_path) as connection:
        connection.execute("BEGIN IMMEDIATE")
        existing = connection.execute(
            "SELECT stage, status FROM pipeline_runs WHERE run_id = ?", (run_id,)
        ).fetchone()
        if existing is not None:
            connection.rollback()
            return None
        orphan_count = connection.execute(
            "SELECT COUNT(*) FROM keyword_observations WHERE run_id = ?", (run_id,)
        ).fetchone()[0]
        if orphan_count:
            raise RuntimeError("Registry contains orphan observations for the unpublished run")
        marker = {
            "source_sha256": source_digest,
            "region_id": str(region_id),
            "row_count": len(records),
            "skipped_rows": skipped,
            "source_file": original_source_file,
            "collected_at": original_timestamp,
        }
        config = {"source": "csv_import", _IMPORT_MARKER: marker}
        connection.execute(
            """INSERT INTO pipeline_runs(
                   run_id, stage, status, started_at, config_json
               ) VALUES (?, 'wordstat_collection', 'running', ?, ?)""",
            (run_id, original_timestamp,
             json.dumps(config, sort_keys=True, separators=(",", ":"))),
        )
        keyword_details: dict[str, tuple[str, str]] = {}
        for record in records:
            keyword_details.setdefault(
                record["keyword_id"],
                (record["normalized_query"], record["display_query"]),
            )
        for row in rows:
            keyword_id = row[1]
            normalized, display = keyword_details[keyword_id]
            connection.execute(
                """INSERT OR IGNORE INTO keywords(
                       keyword_id, normalized_query, display_query,
                       first_seen_at, created_at
                   ) VALUES (?, ?, ?, ?, ?)""",
                (keyword_id, normalized, display, original_timestamp, original_timestamp),
            )
            keyword = connection.execute(
                "SELECT normalized_query FROM keywords WHERE keyword_id = ?",
                (keyword_id,),
            ).fetchone()
            if keyword is None or keyword["normalized_query"] != normalized:
                raise RuntimeError("keyword identity conflict while adopting published partition")
            connection.execute(
                """INSERT INTO keyword_observations(
                       observation_id, keyword_id, run_id, base_phrase,
                       region_id, impressions, collected_at, source_file, source_row
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                tuple(row),
            )
        connection.commit()

    return {
        "run_id": run_id, "source_sha256": source_digest, "rows": len(records),
        "skipped_rows": skipped, "status": "running",
        "action": "adopted_published_partition",
    }


def _verify_local_partition_inventory(
    partition_dir: str | Path,
    *,
    run_id: str,
    partition_metadata: dict[str, Any],
) -> Path:
    """Fail closed on symlinks, undeclared files, sidecars and manifest drift."""
    root = Path(partition_dir)
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError("partition directory is missing, symlinked, or not a directory")
    manifest_path = root / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise RuntimeError("partition manifest is missing or unsafe")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("partition manifest cannot be read safely") from exc
    if (not isinstance(manifest, dict)
            or type(manifest.get("schema_version")) is not int
            or manifest.get("schema_version") != 1
            or not isinstance(manifest.get("partitions"), list)):
        raise RuntimeError("partition manifest schema or inventory is invalid")

    declared_files = {"manifest.json"}
    matching_entries = []
    seen_runs = set()
    seen_files = set()
    for entry in manifest["partitions"]:
        if not isinstance(entry, dict):
            raise RuntimeError("partition manifest contains a malformed entry")
        entry_run = entry.get("run_id")
        filename = entry.get("file")
        if (not isinstance(entry_run, str) or not entry_run.strip()
                or not isinstance(filename, str) or not filename
                or Path(filename).name != filename
                or filename in {"manifest.json", ".partition-manifest.lock.sqlite"}):
            raise RuntimeError("partition manifest contains an unsafe identity")
        if entry_run in seen_runs or filename in seen_files:
            raise RuntimeError("partition manifest contains duplicate run or file identities")
        seen_runs.add(entry_run)
        seen_files.add(filename)
        declared_files.add(filename)
        candidate = root / filename
        if candidate.is_symlink() or not candidate.is_file():
            raise RuntimeError(f"declared partition is missing or unsafe: {filename}")
        if entry_run == run_id:
            matching_entries.append(entry)

    if len(matching_entries) != 1:
        raise RuntimeError("requested run is missing or duplicated in local partition manifest")
    lock_path = root / ".partition-manifest.lock.sqlite"
    if lock_path.is_symlink() or (lock_path.exists() and not lock_path.is_file()):
        raise RuntimeError("partition manifest lock path is unsafe")
    allowed_names = declared_files | (
        {".partition-manifest.lock.sqlite"} if lock_path.exists() else set()
    )
    try:
        actual_names = {item.name for item in root.iterdir()}
    except OSError as exc:
        raise RuntimeError("partition directory inventory cannot be inspected") from exc
    if actual_names != allowed_names:
        unexpected = sorted(actual_names - allowed_names)
        missing = sorted(allowed_names - actual_names)
        raise RuntimeError(
            "partition directory inventory mismatch"
            + (f"; unexpected={unexpected}" if unexpected else "")
            + (f"; missing={missing}" if missing else "")
        )

    entry = matching_entries[0]
    expected_fields = {
        "run_id": run_id,
        "file": partition_metadata.get("file"),
        "rows": partition_metadata.get("rows"),
        "schema_version": partition_metadata.get("schema_version"),
        "sha256": partition_metadata.get("sha256"),
    }
    if any(entry.get(key) != value for key, value in expected_fields.items()):
        raise RuntimeError("local partition manifest identity differs from import metadata")
    partition = root / entry["file"]
    if _sha256(partition) != entry["sha256"]:
        raise RuntimeError("local partition bytes differ from the local manifest")
    return partition


def register_exported_partition(
    db_path: str | Path,
    *,
    partition_metadata: dict[str, Any],
    partition_path: str | Path,
    storage_locator: str,
    verified_at: str | None = None,
) -> str:
    """Register verified local partition identities in the central catalog."""
    path = Path(partition_path)
    path = _verify_local_partition_inventory(
        path.parent, run_id=partition_metadata.get("run_id", ""),
        partition_metadata=partition_metadata,
    )
    if path != Path(partition_path):
        raise RuntimeError("verified partition path differs from requested path")
    digest = _sha256(path)
    if digest != partition_metadata.get("sha256"):
        raise RuntimeError("local partition SHA-256 differs from export manifest")
    uri = f"{path.resolve().as_uri()}?mode=ro"
    source = sqlite3.connect(uri, uri=True)
    try:
        integrity = source.execute("PRAGMA integrity_check").fetchone()
        if integrity is None or integrity[0] != "ok":
            raise RuntimeError("partition SQLite integrity_check failed")
        rows = source.execute(
            "SELECT observation_id, keyword_id, region_id, run_id FROM keyword_observations ORDER BY observation_id"
        ).fetchall()
    finally:
        source.close()
    if len(rows) != partition_metadata.get("rows"):
        raise RuntimeError("partition row count differs from export manifest")
    if any(row[3] != partition_metadata.get("run_id") for row in rows):
        raise RuntimeError("partition contains observations from a different run")
    run_id = partition_metadata["run_id"]
    partition_id = "wordstat-" + hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:20]
    initialize_database(db_path)
    timestamp = verified_at or now_utc()
    with connect(db_path) as connection:
        # executescript() inside ensure_catalog_schema may implicitly commit,
        # so finish additive DDL before acquiring the write reservation.
        ensure_catalog_schema(connection)
        # Keep registry comparison, existing-catalog check, and catalog/index
        # registration in one serialized transaction.
        connection.execute("BEGIN IMMEDIATE")
        expected_rows = connection.execute(
            """SELECT observation_id, keyword_id, run_id, base_phrase, region_id,
                      impressions, collected_at, source_file, source_row
               FROM keyword_observations WHERE run_id = ? ORDER BY observation_id""",
            (run_id,),
        ).fetchall()
        partition_rows = None
        partition_uri = f"{path.resolve().as_uri()}?mode=ro"
        partition_db = sqlite3.connect(partition_uri, uri=True)
        try:
            partition_rows = partition_db.execute(
                """SELECT observation_id, keyword_id, run_id, base_phrase, region_id,
                          impressions, collected_at, source_file, source_row
                   FROM keyword_observations ORDER BY observation_id"""
            ).fetchall()
        finally:
            partition_db.close()
        if [tuple(row) for row in partition_rows] != [tuple(row) for row in expected_rows]:
            raise RuntimeError("partition rows do not exactly match registry observations")
        existing = connection.execute(
            """SELECT partition_id, run_id, file_name, schema_version, row_count,
                      sha256, storage_locator, verified_at
               FROM observation_partitions WHERE partition_id = ? OR run_id = ?""",
            (partition_id, run_id),
        ).fetchone()
        if existing is not None:
            expected_identity = (
                partition_id, run_id, partition_metadata["file"],
                partition_metadata["schema_version"], partition_metadata["rows"],
                digest, storage_locator,
            )
            if tuple(existing[:7]) != expected_identity:
                raise RuntimeError("existing partition catalog identity conflicts with export")
            timestamp = existing[7]
        return register_partition(
            connection,
            partition_id=partition_id,
            run_id=run_id,
            file_name=partition_metadata["file"],
            schema_version=partition_metadata["schema_version"],
            row_count=partition_metadata["rows"],
            sha256=digest,
            storage_locator=storage_locator,
            verified_at=timestamp,
            observation_records=[(row[0], row[1], str(row[2])) for row in rows],
        )


def verify_partition_catalog(
    db_path: str | Path,
    *,
    partition_metadata: dict[str, Any],
    storage_locator: str,
) -> dict[str, Any]:
    """Verify exact catalog metadata and observation ID index for one run."""
    run_id = partition_metadata["run_id"]
    partition_id = "wordstat-" + hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:20]
    with connect(db_path) as connection:
        # Complete additive DDL before BEGIN: executescript() may implicitly
        # commit an active transaction. All verification SELECTs then share
        # one stable read snapshot.
        ensure_catalog_schema(connection)
        connection.execute("BEGIN")
        row = connection.execute(
            """SELECT partition_id, run_id, file_name, schema_version, row_count,
                      sha256, storage_locator
               FROM observation_partitions WHERE partition_id = ?""",
            (partition_id,),
        ).fetchone()
        expected = (
            partition_id, run_id, partition_metadata["file"],
            partition_metadata["schema_version"], partition_metadata["rows"],
            partition_metadata["sha256"], storage_locator,
        )
        if row is None or tuple(row) != expected:
            raise RuntimeError("partition catalog metadata is missing or mismatched")
        index_records = connection.execute(
            """SELECT observation_id, keyword_id, region_id, run_id
               FROM observation_index WHERE partition_id = ? ORDER BY observation_id""",
            (partition_id,),
        ).fetchall()
        count = connection.execute(
            "SELECT COUNT(*) FROM observation_index WHERE partition_id = ?",
            (partition_id,),
        ).fetchone()[0]
        if count != partition_metadata["rows"] or len(index_records) != count:
            raise RuntimeError("partition observation index count mismatch")
        registry_records = connection.execute(
            """SELECT observation_id, keyword_id, region_id, run_id
               FROM keyword_observations WHERE run_id = ? ORDER BY observation_id""",
            (run_id,),
        ).fetchall()
        if [tuple(item) for item in index_records] != [tuple(item) for item in registry_records]:
            raise RuntimeError("partition index provenance does not exactly match registry observations")
        if any(not item[1] or not item[2] for item in index_records):
            raise RuntimeError("partition index contains incomplete observation provenance")
        return {"run_id": run_id, "partition_id": partition_id, "rows": count}


def _finalize_registry_import_locked(
    db_path: str | Path,
    *,
    run_id: str,
    source_sha256: str,
    partition_metadata: dict[str, Any],
    storage_locator: str,
    partition_path: str | Path,
) -> dict[str, Any]:
    """Atomically mark a prepared run succeeded only after catalog verification."""
    if partition_metadata.get("run_id") != run_id:
        raise ValueError("partition metadata run_id mismatch")
    partition_file = _verify_local_partition_inventory(
        Path(partition_path).parent, run_id=run_id,
        partition_metadata=partition_metadata,
    )
    if partition_file != Path(partition_path):
        raise RuntimeError("finalization partition path differs from verified inventory")
    if _sha256(partition_file) != partition_metadata.get("sha256"):
        raise RuntimeError("finalization partition file has a different SHA-256")
    partition_id = "wordstat-" + hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:20]
    with connect(db_path) as connection:
        ensure_catalog_schema(connection)
        connection.execute("BEGIN IMMEDIATE")
        run = connection.execute(
            "SELECT status, config_json FROM pipeline_runs WHERE run_id = ?", (run_id,)
        ).fetchone()
        if run is None or run["status"] not in {"running", "succeeded"}:
            raise RuntimeError("only a prepared partitioned import can be finalized")
        config = json.loads(run["config_json"] or "{}")
        marker = config.get(_IMPORT_MARKER)
        if not isinstance(marker, dict) or marker.get("source_sha256") != source_sha256:
            raise RuntimeError("run source digest does not match prepared CSV")
        if marker.get("row_count") != partition_metadata.get("rows"):
            raise RuntimeError("prepared row count does not match partition")
        catalog = connection.execute(
            """SELECT run_id, file_name, schema_version, row_count, sha256, storage_locator
               FROM observation_partitions WHERE partition_id = ?""",
            (partition_id,),
        ).fetchone()
        expected_catalog = (
            run_id, partition_metadata["file"], partition_metadata["schema_version"],
            partition_metadata["rows"], partition_metadata["sha256"], storage_locator,
        )
        if catalog is None or tuple(catalog) != expected_catalog:
            raise RuntimeError("verified partition catalog entry is required before finalization")
        indexed = connection.execute(
            "SELECT COUNT(*) FROM observation_index WHERE partition_id = ?", (partition_id,)
        ).fetchone()[0]
        observed = connection.execute(
            "SELECT COUNT(*) FROM keyword_observations WHERE run_id = ?", (run_id,)
        ).fetchone()[0]
        if indexed != partition_metadata["rows"] or observed != indexed:
            raise RuntimeError("registry observations and partition index are not in parity")
        indexed_records = connection.execute(
            """SELECT observation_id, keyword_id, region_id, run_id
               FROM observation_index WHERE partition_id = ? ORDER BY observation_id""",
            (partition_id,),
        ).fetchall()
        observed_provenance = connection.execute(
            """SELECT observation_id, keyword_id, region_id, run_id
               FROM keyword_observations WHERE run_id = ? ORDER BY observation_id""",
            (run_id,),
        ).fetchall()
        if [tuple(row) for row in indexed_records] != [tuple(row) for row in observed_provenance]:
            raise RuntimeError("registry observation provenance and compact index differ")
        if any(not row[1] or not row[2] for row in indexed_records):
            raise RuntimeError("compact observation index contains incomplete provenance")
        partition_uri = f"{partition_file.resolve().as_uri()}?mode=ro"
        partition_db = sqlite3.connect(partition_uri, uri=True)
        try:
            integrity = partition_db.execute("PRAGMA integrity_check").fetchone()
            if integrity is None or integrity[0] != "ok":
                raise RuntimeError("finalization partition failed SQLite integrity_check")
            partition_rows = partition_db.execute(
                """SELECT observation_id, keyword_id, run_id, base_phrase, region_id,
                          impressions, collected_at, source_file, source_row
                   FROM keyword_observations ORDER BY observation_id"""
            ).fetchall()
        finally:
            partition_db.close()
        registry_rows = connection.execute(
            """SELECT observation_id, keyword_id, run_id, base_phrase, region_id,
                      impressions, collected_at, source_file, source_row
               FROM keyword_observations WHERE run_id = ? ORDER BY observation_id""",
            (run_id,),
        ).fetchall()
        if [tuple(row) for row in partition_rows] != [tuple(row) for row in registry_rows]:
            raise RuntimeError("registry observation values differ from final partition")
        # The file is outside SQLite's transaction/locking domain. Re-hash
        # after all reads and immediately before the success transition so a
        # replacement or mutation during verification cannot be blessed.
        if not partition_file.is_file() or _sha256(partition_file) != partition_metadata.get("sha256"):
            raise RuntimeError("finalization partition changed during verification")
        if run["status"] == "running":
            connection.execute(
                "UPDATE pipeline_runs SET status='succeeded', finished_at=?, error_summary=NULL WHERE run_id=?",
                (now_utc(), run_id),
            )
        connection.commit()
    return {"run_id": run_id, "status": "succeeded", "rows": partition_metadata["rows"]}



@contextmanager
def _partition_manifest_write_lock(partition_dir: str | Path):
    """Hold the same cross-process SQLite lock used by export/adoption."""
    root = Path(partition_dir)
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError("partition directory is missing, symlinked, or not a directory")
    lock_path = root / ".partition-manifest.lock.sqlite"
    if lock_path.is_symlink() or (lock_path.exists() and not lock_path.is_file()):
        raise RuntimeError("partition manifest lock path is unsafe")
    lock = sqlite3.connect(lock_path, timeout=60)
    try:
        lock.execute("BEGIN IMMEDIATE")
        yield
        lock.commit()
    except Exception:
        lock.rollback()
        raise
    finally:
        lock.close()


def finalize_registry_import(
    db_path: str | Path,
    *,
    run_id: str,
    source_sha256: str,
    partition_metadata: dict[str, Any],
    storage_locator: str,
    partition_path: str | Path,
) -> dict[str, Any]:
    """Finalize while holding the shared partition-directory writer lock."""
    with _partition_manifest_write_lock(Path(partition_path).parent):
        return _finalize_registry_import_locked(
            db_path, run_id=run_id, source_sha256=source_sha256,
            partition_metadata=partition_metadata, storage_locator=storage_locator,
            partition_path=partition_path,
        )


def build_partitioned_import_callbacks(
    db_path: str | Path,
    region_id: str,
    repo: str,
    partition_dir: str | Path,
    remote_verify_dir: str | Path,
    *,
    runner: Callable = subprocess.run,
) -> dict[str, Callable]:
    """Build concrete callbacks consumed by publish_partitioned_import.

    The caller still controls when to invoke the coordinator. This factory
    performs no network or GitHub operations until the returned callbacks are
    called by that coordinator.
    """
    database = Path(db_path)
    partitions = Path(partition_dir)
    verify_root = Path(remote_verify_dir)
    exported_by_run: dict[str, dict[str, Any]] = {}
    source_digest_by_run: dict[str, str] = {}
    adopted_by_run: dict[str, Path] = {}
    if not isinstance(repo, str) or "/" not in repo:
        raise ValueError("repo must be an owner/name repository identifier")

    def validate_remote_manifest(
        run_id: str, entry: dict, remote_manifest: dict,
    ) -> str:
        """Recheck the complete cross-layer identity at every catalog boundary."""
        source_digest = source_digest_by_run.get(run_id)
        if source_digest is None:
            raise RuntimeError("source CSV digest is unavailable for partition verification")
        expected = {
            "schema_version": 2,
            "run_id": run_id,
            "file": entry.get("file"),
            "sha256": entry.get("sha256"),
            "source_sha256": source_digest,
        }
        mismatches = [
            key for key, value in expected.items()
            if remote_manifest.get(key) != value
        ]
        size_bytes = remote_manifest.get("size_bytes")
        local_partition = partitions / entry.get("file", "")
        expected_size = (
            local_partition.stat().st_size
            if local_partition.is_file() and not local_partition.is_symlink()
            else None
        )
        if (type(size_bytes) is not int or size_bytes <= 0
                or expected_size is None or size_bytes != expected_size):
            mismatches.append("size_bytes")
        if mismatches:
            raise RuntimeError(
                "remote partition manifest identity mismatch: "
                + ", ".join(sorted(set(mismatches)))
            )
        return source_digest

    def prepare_registry(source: Path, run_id: str, expected_digest: str) -> dict:
        remote_partition_path: Path | None = None
        # A Release can outlive the central registry snapshot. If it exists,
        # verify/download it first and adopt its original row provenance before
        # preparing a fresh timestamped import.
        if partition_release_exists(repo, run_id, runner=runner):
            remote_path, release_manifest = download_release_partition(
                repo, run_id, verify_root / run_id, runner=runner,
                return_manifest=True,
            )
            if (release_manifest.get("schema_version") != 2
                    or release_manifest.get("source_sha256") != expected_digest):
                raise RuntimeError(
                    "published partition is not cryptographically bound to this exact durable CSV"
                )
            remote_partition_path = remote_path
            adopted = adopt_published_partition(
                source, database, region_id, run_id, remote_path,
            )
            if adopted is not None:
                if adopted["source_sha256"] != expected_digest:
                    raise RuntimeError("adopted partition CSV digest differs from coordinator source digest")
                adopted_by_run[run_id] = remote_path
                source_digest_by_run[run_id] = expected_digest
                return adopted

        result = prepare_registry_import(
            source, database, region_id, run_id, allow_empty=True,
        )
        if result["source_sha256"] != expected_digest:
            raise RuntimeError("prepared CSV digest differs from coordinator source digest")
        source_digest_by_run[run_id] = expected_digest
        if remote_partition_path is not None:
            # The registry already contained this run, so prepare_registry_import
            # performed exact CSV/row/provenance checks. Reuse the published
            # SQLite bytes rather than regenerate a potentially different file.
            adopted_by_run[run_id] = remote_partition_path
        return result

    def export_partition(run_id: str) -> dict:
        if run_id in adopted_by_run:
            metadata = adopt_run_partition_file(
                adopted_by_run[run_id], partitions, run_id,
            )
        else:
            metadata = export_run_partition(database, partitions, run_id)
        local_path = _verify_local_partition_inventory(
            partitions, run_id=run_id, partition_metadata=metadata,
        )
        exported_by_run[run_id] = dict(metadata)
        return {**metadata, "path": str(local_path)}

    def upload_partition(run_id: str, partition_path: Path) -> dict:
        source_digest = source_digest_by_run.get(run_id)
        if source_digest is None:
            raise RuntimeError("source CSV digest must be prepared before partition publication")
        return upload_release_partition(
            repo, run_id, partition_path, runner=runner,
            source_sha256=source_digest,
        )

    def verify_remote(run_id: str, local_path: Path, remote_manifest: dict) -> dict:
        expected_source_digest = source_digest_by_run.get(run_id)
        if (remote_manifest.get("schema_version") != 2
                or remote_manifest.get("source_sha256") != expected_source_digest):
            raise RuntimeError("remote partition manifest is not bound to the prepared CSV digest")
        destination = verify_root / run_id
        restored = download_release_partition(repo, run_id, destination, runner=runner)
        if restored.name != remote_manifest.get("file"):
            raise RuntimeError("remote read-back filename differs from upload manifest")
        if restored.stat().st_size != remote_manifest.get("size_bytes"):
            raise RuntimeError("remote read-back size differs from upload manifest")
        if _sha256(restored) != remote_manifest.get("sha256"):
            raise RuntimeError("remote read-back SHA-256 differs from upload manifest")
        uri = f"{restored.resolve().as_uri()}?mode=ro"
        remote_db = sqlite3.connect(uri, uri=True)
        try:
            integrity = remote_db.execute("PRAGMA integrity_check").fetchone()
            if integrity is None or integrity[0] != "ok":
                raise RuntimeError("remote partition failed SQLite integrity_check")
            row_count = remote_db.execute(
                "SELECT COUNT(*) FROM keyword_observations"
            ).fetchone()[0]
            foreign_rows = remote_db.execute(
                "SELECT COUNT(*) FROM keyword_observations WHERE run_id != ?",
                (run_id,),
            ).fetchone()[0]
            expected = exported_by_run.get(run_id)
            if expected is None or row_count != expected.get("rows") or foreign_rows:
                raise RuntimeError("remote partition row count or run identity mismatch")
            columns = {
                row[1] for row in remote_db.execute(
                    "PRAGMA table_info(keyword_observations)"
                )
            }
            required_columns = {
                "observation_id", "keyword_id", "run_id", "base_phrase",
                "region_id", "impressions", "collected_at", "source_file", "source_row",
            }
            if columns != required_columns:
                raise RuntimeError("remote partition schema differs from expected schema")
        finally:
            remote_db.close()
        if _sha256(local_path) != _sha256(restored):
            raise RuntimeError("remote partition bytes differ from local exported partition")
        return {"path": str(restored), "rows": row_count, "sha256": _sha256(restored)}

    def storage_locator(run_id: str) -> str:
        return f"gh://{repo}/releases/tag/wordstat-{run_id}"

    def register_catalog(run_id: str, entry: dict, remote_manifest: dict) -> str:
        validate_remote_manifest(run_id, entry, remote_manifest)
        return register_exported_partition(
            database,
            partition_metadata=entry,
            partition_path=partitions / entry["file"],
            storage_locator=storage_locator(run_id),
        )

    def verify_catalog(run_id: str, entry: dict, remote_manifest: dict) -> dict:
        validate_remote_manifest(run_id, entry, remote_manifest)
        _verify_local_partition_inventory(
            partitions, run_id=run_id, partition_metadata=entry,
        )
        return verify_partition_catalog(
            database, partition_metadata=entry,
            storage_locator=storage_locator(run_id),
        )

    def finalize_run(run_id: str, source_digest: str, entry: dict) -> dict:
        return finalize_registry_import(
            database, run_id=run_id, source_sha256=source_digest,
            partition_metadata=entry, storage_locator=storage_locator(run_id),
            partition_path=partitions / entry["file"],
        )

    return {
        "prepare_registry": prepare_registry,
        "export_partition": export_partition,
        "upload_partition": upload_partition,
        "verify_remote": verify_remote,
        "register_catalog": register_catalog,
        "verify_catalog": verify_catalog,
        "finalize_run": finalize_run,
    }

def publish_partitioned_csv(
    csv_path: str | Path,
    run_id: str,
    db_path: str | Path,
    region_id: str,
    repo: str,
    partition_dir: str | Path,
    remote_verify_dir: str | Path,
    *,
    runner: Callable = subprocess.run,
) -> dict[str, Any]:
    """Run the full restore-safe partition publication protocol for one CSV."""
    from scripts.importers.partitioned_wordstat_importer import publish_partitioned_import

    callbacks = build_partitioned_import_callbacks(
        db_path, region_id, repo, partition_dir, remote_verify_dir, runner=runner,
    )
    return publish_partitioned_import(csv_path, run_id, **callbacks)
