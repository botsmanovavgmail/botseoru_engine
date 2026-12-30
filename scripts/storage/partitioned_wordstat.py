"""Export and read Wordstat observations as independent SQLite partitions.

This is an additive migration primitive. It deliberately does not delete or
rewrite rows in the canonical registry; production readers/writers must be
switched to this store in a later, separately tested migration.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import tempfile
from contextlib import contextmanager
from pathlib import Path

from common.config import canonical_region_id
from typing import Iterator, Sequence

OBSERVATION_COLUMNS = (
    "observation_id",
    "keyword_id",
    "run_id",
    "base_phrase",
    "region_id",
    "impressions",
    "collected_at",
    "source_file",
    "source_row",
)

PARTITION_SCHEMA = """
CREATE TABLE keyword_observations (
    observation_id TEXT PRIMARY KEY,
    keyword_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    base_phrase TEXT NOT NULL,
    region_id TEXT NOT NULL,
    impressions INTEGER NOT NULL CHECK (impressions >= 0),
    collected_at TEXT NOT NULL,
    source_file TEXT,
    source_row INTEGER
);
CREATE INDEX idx_partition_observations_keyword
    ON keyword_observations(keyword_id);
CREATE INDEX idx_partition_observations_run
    ON keyword_observations(run_id);
"""


def _safe_run_id(run_id: str) -> str:
    value = re.sub(r"[^A-Za-z0-9_.-]+", "-", run_id.strip()).strip(".-")
    if not value:
        raise ValueError("run_id must contain at least one safe character")
    return value[:100]


def _partition_filename(run_id: str) -> str:
    """Keep distinct raw run IDs from colliding after filename sanitization."""
    safe = _safe_run_id(run_id)
    suffix = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:16]
    return f"wordstat-{safe}-{suffix}.sqlite"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_manifest(path: Path) -> dict:
    """Read legacy v1, provenance-complete v2, and mixed-corpus v3 manifests.

    The top-level schema_version describes the manifest format. Each entry's
    schema_version independently describes the SQLite partition schema.
    Version 1 remains readable for legacy partitions; version 2 requires the
    full durable provenance envelope; version 3 marks provenance per entry.
    """
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise RuntimeError(f"Invalid partition manifest: {path}") from exc
    if not isinstance(manifest, dict):
        raise RuntimeError(f"Unsupported or invalid partition manifest: {path}")
    manifest_version = manifest.get("schema_version")
    if type(manifest_version) is not int or manifest_version not in {1, 2, 3}:
        raise RuntimeError(f"Unsupported or invalid partition manifest: {path}")
    entries = manifest.get("partitions")
    if not isinstance(entries, list):
        raise RuntimeError(f"Partition manifest 'partitions' must be a list: {path}")

    seen_runs: set[str] = set()
    seen_files: set[str] = set()
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise RuntimeError(f"Invalid partition manifest entry at index {index}")
        run_id = entry.get("run_id")
        filename = entry.get("file")
        digest = entry.get("sha256")
        rows = entry.get("rows")
        if not isinstance(run_id, str) or not run_id.strip():
            raise RuntimeError(f"Invalid run_id in partition manifest entry {index}")
        if (
            not isinstance(filename, str)
            or not filename
            or Path(filename).name != filename
            or filename != _partition_filename(run_id)
        ):
            raise RuntimeError(f"Unsafe or mismatched partition filename: {filename!r}")
        if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise RuntimeError(f"Invalid partition SHA-256 for {filename}")
        if isinstance(rows, bool) or not isinstance(rows, int) or rows < 0:
            raise RuntimeError(f"Invalid partition row count for {filename}")
        if type(entry.get("schema_version")) is not int or entry.get("schema_version") != 1:
            raise RuntimeError(f"Unsupported partition SQLite schema version for {filename}")
        provenance_version = (
            entry.get("provenance_version", 2) if manifest_version == 3 else manifest_version
        )
        if manifest_version == 3 and type(provenance_version) is not int:
            raise RuntimeError(f"Invalid provenance_version for {filename}")
        if provenance_version not in {1, 2}:
            raise RuntimeError(f"Unsupported provenance_version for {filename}")
        if provenance_version == 1:
            if any(key in entry for key in (
                "source_sha256", "region_id", "collected_at", "source_file", "skipped_rows"
            )):
                raise RuntimeError(f"Legacy provenance entry contains partial v2 fields: {filename}")
        else:
            source_digest = entry.get("source_sha256")
            region_id = entry.get("region_id")
            collected_at = entry.get("collected_at")
            source_file = entry.get("source_file")
            skipped_rows = entry.get("skipped_rows")
            if (not isinstance(source_digest, str)
                    or re.fullmatch(r"[0-9a-f]{64}", source_digest) is None):
                raise RuntimeError(f"Invalid source CSV SHA-256 for {filename}")
            if (not isinstance(region_id, str) or not region_id.strip()
                    or canonical_region_id(region_id) != region_id):
                raise RuntimeError(f"Missing or non-canonical region provenance for {filename}")
            if not isinstance(collected_at, str) or not collected_at.strip():
                raise RuntimeError(f"Missing collected_at provenance for {filename}")
            if not isinstance(source_file, str) or not source_file.strip():
                raise RuntimeError(f"Missing source_file provenance for {filename}")
            if (isinstance(skipped_rows, bool) or not isinstance(skipped_rows, int)
                    or skipped_rows < 0):
                raise RuntimeError(f"Invalid skipped_rows provenance for {filename}")
            if rows == 0 and skipped_rows != 0:
                raise RuntimeError(f"Empty partition has skipped source rows: {filename}")
            if manifest_version == 3:
                entry["provenance_version"] = provenance_version
        if run_id in seen_runs:
            raise RuntimeError(f"Duplicate run_id in partition manifest: {run_id}")
        if filename in seen_files:
            raise RuntimeError(f"Duplicate partition filename in manifest: {filename}")
        seen_runs.add(run_id)
        seen_files.add(filename)
    return manifest


def _export_run_partition_unlocked(
    source_db: str | Path,
    partition_dir: str | Path,
    run_id: str,
    *,
    batch_size: int = 1000,
) -> dict:
    """Export one run's observations atomically with bounded memory use."""
    if not isinstance(batch_size, int) or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")

    source = Path(source_db)
    destination_dir = Path(partition_dir)
    if not source.is_file():
        raise FileNotFoundError(f"Source SQLite database not found: {source}")
    destination_dir.mkdir(parents=True, exist_ok=True)

    filename = _partition_filename(run_id)
    destination = destination_dir / filename
    manifest_path = destination_dir / "manifest.json"
    manifest = (
        _load_manifest(manifest_path)
        if manifest_path.exists()
        else {"schema_version": 1, "partitions": []}
    )
    if manifest["schema_version"] == 2:
        raise RuntimeError(
            "legacy registry exporter cannot modify a provenance-complete v2 manifest"
        )

    source_uri = f"{source.resolve().as_uri()}?mode=ro"
    source_conn = sqlite3.connect(source_uri, uri=True)
    source_conn.row_factory = sqlite3.Row
    source_conn.execute("PRAGMA query_only=ON")

    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{filename}.", suffix=".tmp", dir=destination_dir
    )
    os.close(fd)
    temporary = Path(temporary_name)
    row_count = 0
    try:
        columns = {
            row["name"]
            for row in source_conn.execute("PRAGMA table_info(keyword_observations)")
        }
        missing = set(OBSERVATION_COLUMNS) - columns
        if missing:
            raise RuntimeError(
                "keyword_observations is missing columns: " + ", ".join(sorted(missing))
            )
        cursor = source_conn.execute(
            """SELECT observation_id, keyword_id, run_id, base_phrase, region_id,
                      impressions, collected_at, source_file, source_row
               FROM keyword_observations WHERE run_id=?
               ORDER BY observation_id""",
            (run_id,),
        )

        target = sqlite3.connect(temporary)
        try:
            target.execute("PRAGMA journal_mode=DELETE")
            target.executescript(PARTITION_SCHEMA)
            placeholders = ",".join("?" for _ in OBSERVATION_COLUMNS)
            insert_sql = f"INSERT INTO keyword_observations VALUES ({placeholders})"
            while True:
                batch = cursor.fetchmany(batch_size)
                if not batch:
                    break
                target.executemany(
                    insert_sql,
                    [tuple(row[column] for column in OBSERVATION_COLUMNS) for row in batch],
                )
                row_count += len(batch)

            target.commit()
            check = target.execute("PRAGMA integrity_check").fetchone()[0]
            if check != "ok":
                raise RuntimeError(f"Partition integrity_check failed: {check}")
            actual = target.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0]
            if actual != row_count:
                raise RuntimeError(f"Partition row count mismatch: {actual} != {row_count}")
        finally:
            target.close()

        # A run partition is immutable once materialized. Reusing the exact
        # bytes is safe; replacing different bytes could invalidate the old
        # manifest if the subsequent manifest write fails.
        if destination.exists():
            if _sha256(temporary) != _sha256(destination):
                raise RuntimeError(
                    f"Refusing to overwrite existing partition with different content: {destination}"
                )
            temporary.unlink()
        else:
            os.replace(temporary, destination)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    finally:
        source_conn.close()

    entry = {
        "run_id": run_id,
        "file": filename,
        "rows": row_count,
        "sha256": _sha256(destination),
        "schema_version": 1,
    }
    partitions = [item for item in manifest["partitions"] if item["run_id"] != run_id]
    partitions.append(entry)
    manifest["partitions"] = sorted(partitions, key=lambda item: item["run_id"])
    _write_manifest_atomically(manifest_path, manifest)

    return entry


def export_run_partition(
    source_db: str | Path,
    partition_dir: str | Path,
    run_id: str,
    *,
    batch_size: int = 1000,
) -> dict:
    """Serialize exports sharing a directory, including manifest publication.

    SQLite's write lock is held in a small sidecar database for the complete
    export. This is cross-process and portable, unlike a process-local mutex.
    """
    destination_dir = Path(partition_dir)
    destination_dir.mkdir(parents=True, exist_ok=True)
    lock_path = destination_dir / ".partition-manifest.lock.sqlite"
    lock = sqlite3.connect(lock_path, timeout=60)
    try:
        lock.execute("BEGIN IMMEDIATE")
        result = _export_run_partition_unlocked(
            source_db, destination_dir, run_id, batch_size=batch_size,
        )
        lock.commit()
        return result
    except Exception:
        lock.rollback()
        raise
    finally:
        lock.close()


def _write_manifest_atomically(manifest_path: Path, manifest: dict) -> None:
    """Durably replace a manifest after writing and syncing its complete bytes."""
    manifest_tmp = manifest_path.with_suffix(".json.tmp")
    try:
        with manifest_tmp.open("w", encoding="utf-8", newline="") as stream:
            stream.write(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(manifest_tmp, manifest_path)
        directory_fd = os.open(manifest_path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        manifest_tmp.unlink(missing_ok=True)


def register_streaming_partition_manifest(
    partition_dir: str | Path, metadata: dict,
) -> dict:
    """Bind a verified streaming-writer result into the local corpus manifest.

    This operation is serialized with legacy exporters/adopters and is
    idempotent. A legacy manifest is promoted to mixed-format v3 rather than
    fabricating provenance for its existing entries.
    """
    required = {
        "run_id", "file", "rows", "sha256", "schema_version",
        "source_sha256", "region_id", "collected_at", "source_file", "skipped_rows",
    }
    if not isinstance(metadata, dict) or not required.issubset(metadata):
        raise ValueError("streaming partition metadata is incomplete")
    if type(metadata["schema_version"]) is not int or metadata["schema_version"] != 1:
        raise ValueError("unsupported streaming SQLite schema version")
    if (not isinstance(metadata["run_id"], str) or not metadata["run_id"].strip()
            or metadata["file"] != _partition_filename(metadata["run_id"])):
        raise ValueError("streaming partition run/file identity is invalid")
    for key in ("sha256", "source_sha256"):
        if not isinstance(metadata[key], str) or re.fullmatch(r"[0-9a-f]{64}", metadata[key]) is None:
            raise ValueError(f"{key} must be a lowercase SHA-256 digest")
    if (not isinstance(metadata["region_id"], str)
            or canonical_region_id(metadata["region_id"]) != metadata["region_id"]):
        raise ValueError("streaming partition region_id is not canonical")
    for key in ("collected_at", "source_file"):
        if not isinstance(metadata[key], str) or not metadata[key].strip():
            raise ValueError(f"{key} must be a non-empty string")
    for key in ("rows", "skipped_rows"):
        if isinstance(metadata[key], bool) or not isinstance(metadata[key], int) or metadata[key] < 0:
            raise ValueError(f"{key} must be a non-negative integer")
    if metadata["rows"] == 0 and metadata["skipped_rows"] != 0:
        raise ValueError("empty partition cannot contain skipped source rows")

    root = Path(partition_dir)
    if root.is_symlink() or not root.is_dir():
        raise ValueError("partition_dir must be an existing real directory")
    lock = sqlite3.connect(root / ".partition-manifest.lock.sqlite", timeout=60)
    try:
        lock.execute("BEGIN IMMEDIATE")
        partition = root / metadata["file"]
        if partition.is_symlink() or not partition.is_file() or _sha256(partition) != metadata["sha256"]:
            raise RuntimeError("streaming partition file is missing, unsafe, or has a different digest")
        uri = partition.resolve().as_uri() + "?mode=ro"
        database = sqlite3.connect(uri, uri=True)
        try:
            integrity = database.execute("PRAGMA integrity_check").fetchone()
            if integrity is None or integrity[0] != "ok":
                raise RuntimeError("streaming partition failed SQLite integrity_check")
            row = database.execute(
                """SELECT COUNT(*), COUNT(DISTINCT run_id), MIN(run_id),
                          COUNT(DISTINCT region_id), MIN(region_id),
                          COUNT(DISTINCT collected_at), MIN(collected_at),
                          COUNT(DISTINCT source_file), MIN(source_file)
                   FROM keyword_observations"""
            ).fetchone()
        finally:
            database.close()
        if (row[0] != metadata["rows"] or row[1] > 1
                or (row[1] == 1 and row[2] != metadata["run_id"])
                or (row[0] > 0 and (
                    row[3] != 1 or row[4] != metadata["region_id"]
                    or row[5] != 1 or row[6] != metadata["collected_at"]
                    or row[7] != 1 or row[8] != metadata["source_file"]
                ))):
            raise RuntimeError("streaming partition rows differ from supplied provenance")

        manifest_path = root / "manifest.json"
        manifest = (
            _load_manifest(manifest_path)
            if manifest_path.exists()
            else {"schema_version": 1, "partitions": []}
        )
        entry = {
            key: metadata[key] for key in (
                "run_id", "file", "rows", "sha256", "schema_version",
                "source_sha256", "region_id", "collected_at", "source_file", "skipped_rows",
            )
        }
        if manifest["schema_version"] == 1:
            manifest["schema_version"] = 3
            for old_entry in manifest["partitions"]:
                old_entry["provenance_version"] = 1
        if manifest["schema_version"] == 3:
            entry["provenance_version"] = 2
        existing = [item for item in manifest["partitions"] if item["run_id"] == entry["run_id"]]
        if existing and existing[0] != entry:
            raise RuntimeError("manifest already contains different metadata for this run")
        if not existing:
            manifest["partitions"].append(entry)
            manifest["partitions"].sort(key=lambda item: item["run_id"])
            _write_manifest_atomically(manifest_path, manifest)
        lock.commit()
        return entry
    except Exception:
        lock.rollback()
        raise
    finally:
        lock.close()



def _adopt_run_partition_file_unlocked(
    source_partition: str | Path,
    partition_dir: str | Path,
    run_id: str,
    *,
    release_metadata: dict | None = None,
) -> dict:
    """Adopt exact verified remote SQLite bytes into the local partition manifest."""
    source = Path(source_partition)
    if not source.is_file() or source.is_symlink():
        raise FileNotFoundError(f"Remote partition is missing or unsafe: {source}")
    destination_dir = Path(partition_dir)
    destination_dir.mkdir(parents=True, exist_ok=True)
    filename = _partition_filename(run_id)
    if source.name != filename:
        raise RuntimeError("Published partition filename does not match the requested run ID")
    destination = destination_dir / filename

    uri = f"{source.resolve().as_uri()}?mode=ro"
    database = sqlite3.connect(uri, uri=True)
    try:
        integrity = database.execute("PRAGMA integrity_check").fetchone()
        if integrity is None or integrity[0] != "ok":
            raise RuntimeError("Adopted partition failed SQLite integrity_check")
        columns = {
            row[1] for row in database.execute("PRAGMA table_info(keyword_observations)")
        }
        if columns != set(OBSERVATION_COLUMNS):
            raise RuntimeError("Adopted partition schema does not match the supported schema")
        rows = database.execute(
            """SELECT COUNT(*), COUNT(DISTINCT run_id), MIN(run_id),
                      COUNT(DISTINCT region_id), MIN(region_id),
                      COUNT(DISTINCT collected_at), MIN(collected_at),
                      COUNT(DISTINCT source_file), MIN(source_file)
               FROM keyword_observations"""
        ).fetchone()
        if rows[1] not in {0, 1} or (rows[1] == 1 and rows[2] != run_id):
            raise RuntimeError("Adopted partition contains a different run identity")
        row_count = rows[0]
        if release_metadata is not None and row_count > 0:
            if (rows[3] != 1 or rows[4] != release_metadata.get("region_id")
                    or rows[5] != 1 or rows[6] != release_metadata.get("collected_at")
                    or rows[7] != 1 or rows[8] != release_metadata.get("source_file")):
                raise RuntimeError("Release provenance differs from adopted partition contents")
        if release_metadata is not None and row_count != release_metadata.get("rows"):
            raise RuntimeError("Release row count differs from adopted partition contents")
    finally:
        database.close()

    digest = _sha256(source)
    if destination.exists():
        if destination.is_symlink() or not destination.is_file() or _sha256(destination) != digest:
            raise RuntimeError("Refusing to overwrite a different local partition during adoption")
    else:
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{filename}.", suffix=".adopt", dir=destination_dir
        )
        temporary = Path(temporary_name)
        try:
            with os.fdopen(descriptor, "wb") as output, source.open("rb") as input_stream:
                for chunk in iter(lambda: input_stream.read(1024 * 1024), b""):
                    output.write(chunk)
                output.flush()
                os.fsync(output.fileno())
            if _sha256(temporary) != digest:
                raise RuntimeError("Adopted partition changed while being copied")
            os.replace(temporary, destination)
        finally:
            temporary.unlink(missing_ok=True)

    entry = {
        "run_id": run_id,
        "file": filename,
        "rows": row_count,
        "sha256": digest,
        "schema_version": 1,
    }
    if release_metadata is not None:
        if not isinstance(release_metadata, dict) or release_metadata.get("schema_version") != 3:
            raise RuntimeError("complete local provenance requires a verified Release manifest v3")
        for key in ("source_sha256", "region_id", "collected_at", "source_file", "skipped_rows"):
            if key not in release_metadata:
                raise RuntimeError(f"Release manifest v3 is missing {key}")
            entry[key] = release_metadata[key]
    manifest_path = destination_dir / "manifest.json"
    manifest = (
        _load_manifest(manifest_path)
        if manifest_path.exists()
        else {"schema_version": 1, "partitions": []}
    )
    if manifest["schema_version"] == 2 and release_metadata is None:
        raise RuntimeError(
            "legacy partition adopter cannot modify a provenance-complete v2 manifest"
        )
    if manifest["schema_version"] == 1 and release_metadata is not None:
        # Mixed legacy/new corpora need an explicit per-entry provenance marker.
        manifest["schema_version"] = 3
        for item in manifest["partitions"]:
            item["provenance_version"] = 1
    if manifest["schema_version"] == 3:
        entry["provenance_version"] = 2 if release_metadata is not None else 1
    existing = [item for item in manifest["partitions"] if item["run_id"] == run_id]
    if existing and existing[0] != entry:
        raise RuntimeError("Local partition manifest conflicts with adopted remote partition")
    partitions = [item for item in manifest["partitions"] if item["run_id"] != run_id]
    partitions.append(entry)
    manifest["partitions"] = sorted(partitions, key=lambda item: item["run_id"])
    _write_manifest_atomically(manifest_path, manifest)
    return entry



def adopt_run_partition_file(
    source_partition: str | Path,
    partition_dir: str | Path,
    run_id: str,
    *,
    release_metadata: dict | None = None,
) -> dict:
    """Serialize exact remote partition adoption with all local exports."""
    destination_dir = Path(partition_dir)
    destination_dir.mkdir(parents=True, exist_ok=True)
    lock = sqlite3.connect(
        destination_dir / ".partition-manifest.lock.sqlite", timeout=60,
    )
    try:
        lock.execute("BEGIN IMMEDIATE")
        result = _adopt_run_partition_file_unlocked(
            source_partition, destination_dir, run_id,
            release_metadata=release_metadata,
        )
        lock.commit()
        return result
    except Exception:
        lock.rollback()
        raise
    finally:
        lock.close()



def _verify_partition_directory_inventory(root: Path, manifest: dict) -> None:
    """Reject undeclared files, symlinks and transient SQLite sidecars."""
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError("partition directory is missing, symlinked, or not a directory")
    manifest_path = root / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise RuntimeError("partition manifest is missing or unsafe")

    declared = {"manifest.json"}
    for entry in manifest["partitions"]:
        filename = entry["file"]
        partition = root / filename
        if partition.is_symlink() or not partition.is_file():
            raise RuntimeError(f"declared partition is missing or unsafe: {filename}")
        declared.add(filename)

    lock_path = root / ".partition-manifest.lock.sqlite"
    if lock_path.is_symlink() or (lock_path.exists() and not lock_path.is_file()):
        raise RuntimeError("partition manifest lock path is unsafe")
    allowed = declared | (
        {".partition-manifest.lock.sqlite"} if lock_path.exists() else set()
    )
    try:
        actual = {item.name for item in root.iterdir()}
    except OSError as exc:
        raise RuntimeError("partition directory inventory cannot be inspected") from exc
    if actual != allowed:
        unexpected = sorted(actual - allowed)
        missing = sorted(allowed - actual)
        raise RuntimeError(
            "partition directory inventory mismatch"
            + (f"; unexpected={unexpected}" if unexpected else "")
            + (f"; missing={missing}" if missing else "")
        )


def populate_partitioned_observations(
    connection: sqlite3.Connection,
    partition_dir: str | Path,
    *,
    batch_size: int = 1000,
) -> int:
    """Load verified partition rows into a TEMP table on an existing connection.

    Partitions are opened independently in read-only mode; none are ATTACHed.
    The operation is savepoint-atomic and never commits the caller's transaction.
    The TEMP table shadows any main.keyword_observations table on this connection.
    """
    if not isinstance(batch_size, int) or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")

    root = Path(partition_dir)
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError("partition directory is missing, symlinked, or not a directory")
    manifest_path = root / "manifest.json"
    if manifest_path.is_symlink():
        raise RuntimeError("partition manifest is missing or unsafe")
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Partition manifest not found: {manifest_path}")
    manifest = _load_manifest(manifest_path)
    _verify_partition_directory_inventory(root, manifest)
    entries = manifest["partitions"]

    existing_temp = connection.execute(
        "SELECT type FROM sqlite_temp_master WHERE name='keyword_observations'"
    ).fetchone()
    if existing_temp is not None:
        raise RuntimeError("TEMP keyword_observations already exists on this connection")

    placeholders = ",".join("?" for _ in OBSERVATION_COLUMNS)
    insert_sql = (
        f"INSERT INTO temp.keyword_observations ({', '.join(OBSERVATION_COLUMNS)}) "
        f"VALUES ({placeholders})"
    )
    expected_columns = set(OBSERVATION_COLUMNS)
    total_rows = 0

    connection.execute("SAVEPOINT load_partitioned_observations")
    try:
        connection.execute(
            """CREATE TEMP TABLE keyword_observations (
                observation_id TEXT PRIMARY KEY,
                keyword_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                base_phrase TEXT NOT NULL,
                region_id TEXT NOT NULL,
                impressions INTEGER NOT NULL,
                collected_at TEXT NOT NULL,
                source_file TEXT,
                source_row INTEGER
            )"""
        )

        for index, entry in enumerate(entries):
            if not isinstance(entry, dict):
                raise RuntimeError(f"Invalid partition manifest entry at index {index}")
            filename = entry.get("file", "")
            if not filename or Path(filename).name != filename:
                raise RuntimeError(f"Unsafe partition filename: {filename!r}")
            path = root / filename
            if not path.is_file():
                raise FileNotFoundError(f"Partition file is missing: {path}")
            if _sha256(path) != entry.get("sha256"):
                raise RuntimeError(f"Partition checksum mismatch: {path}")
            if entry.get("schema_version") != 1:
                raise RuntimeError(f"Unsupported partition schema version: {path}")
            expected_rows = entry.get("rows")
            if not isinstance(expected_rows, int) or expected_rows < 0:
                raise RuntimeError(f"Invalid partition row count: {path}")

            uri = f"{path.resolve().as_uri()}?mode=ro"
            source = sqlite3.connect(uri, uri=True)
            source.row_factory = sqlite3.Row
            try:
                integrity = source.execute("PRAGMA integrity_check").fetchone()
                if integrity is None or integrity[0] != "ok":
                    detail = integrity[0] if integrity else "no result"
                    raise RuntimeError(f"Partition integrity_check failed for {path}: {detail}")
                columns = {
                    row["name"]
                    for row in source.execute("PRAGMA table_info(keyword_observations)")
                }
                if columns != expected_columns:
                    raise RuntimeError(f"Partition schema mismatch: {path}")
                actual_rows = source.execute(
                    "SELECT COUNT(*) FROM keyword_observations"
                ).fetchone()[0]
                if actual_rows != expected_rows:
                    raise RuntimeError(
                        f"Partition row count mismatch for {path}: {actual_rows} != {expected_rows}"
                    )
                foreign_run_rows = source.execute(
                    "SELECT COUNT(*) FROM keyword_observations WHERE run_id != ?",
                    (entry["run_id"],),
                ).fetchone()[0]
                if foreign_run_rows:
                    raise RuntimeError(
                        f"Partition run_id mismatch for {path}: "
                        f"{foreign_run_rows} rows do not belong to {entry['run_id']}"
                    )

                cursor = source.execute(
                    f"SELECT {', '.join(OBSERVATION_COLUMNS)} "
                    "FROM keyword_observations ORDER BY observation_id"
                )
                while True:
                    batch = cursor.fetchmany(batch_size)
                    if not batch:
                        break
                    connection.executemany(
                        insert_sql,
                        [tuple(row[column] for column in OBSERVATION_COLUMNS) for row in batch],
                    )
                    total_rows += len(batch)
            finally:
                source.close()

        connection.execute("RELEASE SAVEPOINT load_partitioned_observations")
        return total_rows
    except Exception:
        connection.execute("ROLLBACK TO SAVEPOINT load_partitioned_observations")
        connection.execute("RELEASE SAVEPOINT load_partitioned_observations")
        raise


@contextmanager
def connect_partitioned_observations(
    partition_dir: str | Path,
    *,
    readonly: bool = True,
    registry_db: str | Path | None = None,
) -> Iterator[sqlite3.Connection]:
    """Expose verified partitions through a unified TEMP table.

    The registry (when supplied) is attached read-only. Partition files are
    opened one at a time in independent read-only connections, so this reader
    does not consume SQLite's ATTACH budget.
    """
    if not readonly:
        raise ValueError("partition databases are always opened read-only")

    # Keep the reader's main database and TEMP observation table on disk.
    # A :memory: connection may otherwise retain the complete corpus in RAM.
    with tempfile.TemporaryDirectory(prefix="wordstat-reader-") as temp_dir:
        reader_db = Path(temp_dir) / "reader.sqlite"
        connection = sqlite3.connect(reader_db)
        connection.row_factory = sqlite3.Row
        try:
            # This must be set before populate_partitioned_observations creates
            # its TEMP table. Fail closed if this SQLite build ignores the mode.
            connection.execute("PRAGMA temp_store=FILE")
            if connection.execute("PRAGMA temp_store").fetchone()[0] != 1:
                raise RuntimeError("SQLite did not enable file-backed TEMP storage")
            if registry_db is not None:
                registry_path = Path(registry_db)
                if not registry_path.is_file():
                    raise FileNotFoundError(f"Registry database not found: {registry_path}")
                registry_uri = f"{registry_path.resolve().as_uri()}?mode=ro"
                connection.execute("ATTACH DATABASE ? AS registry", (registry_uri,))
                # Preserve legacy consumer SQL: registry tables remain available
                # by their original unqualified names through read-only TEMP views.
                registry_tables = connection.execute(
                    """SELECT name FROM registry.sqlite_master
                       WHERE type='table' AND name NOT LIKE 'sqlite_%'
                       ORDER BY name"""
                ).fetchall()
                for table_row in registry_tables:
                    table_name = table_row["name"]
                    if table_name == "keyword_observations":
                        continue  # The partition-backed TEMP table owns this name.
                    escaped = table_name.replace('"', '""')
                    connection.execute(
                        f'CREATE TEMP VIEW "{escaped}" AS '
                        f'SELECT * FROM registry."{escaped}"'
                    )

            populate_partitioned_observations(connection, partition_dir)
            yield connection
        finally:
            connection.close()

def partition_manifest(partition_dir: str | Path) -> Sequence[dict]:
    """Return a validated shallow copy of the manifest entries."""
    path = Path(partition_dir) / "manifest.json"
    data = _load_manifest(path)
    return tuple(dict(entry) for entry in data["partitions"])
