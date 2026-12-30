"""Stream a Wordstat CSV directly into an immutable per-run SQLite partition.

This D43 primitive intentionally does not touch the central registry or publish
a manifest. The caller must persist the run's collected_at/source_file intent
before calling it, then bind the returned metadata into the catalog/manifest in
a later migration stage.
"""
from __future__ import annotations

import csv
import hashlib
import io
import os
import re
import sqlite3
import subprocess
import tempfile
import uuid
from pathlib import Path
from typing import Callable
from typing import Any, BinaryIO

from common.config import canonical_region_id
from scripts.importers.wordstat_importer import (
    NAMESPACE,
    keyword_id_for,
    normalize_query,
    parse_count,
)
from scripts.storage.partitioned_wordstat import (
    PARTITION_SCHEMA,
    _partition_filename,
    _sha256,
    register_streaming_partition_manifest,
    adopt_run_partition_file,
)

_REQUIRED_HEADERS = {
    "Базовый запрос",
    "Поисковая фраза",
    "Количество показов (в месяц)",
}
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class _HashingRawReader(io.RawIOBase):
    """Hash the exact source bytes as the CSV decoder consumes them."""

    def __init__(self, source: BinaryIO, digest: Any) -> None:
        super().__init__()
        self._source = source
        self._digest = digest

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        chunk = self._source.read(len(buffer))
        if not chunk:
            return 0
        self._digest.update(chunk)
        buffer[: len(chunk)] = chunk
        return len(chunk)

    def close(self) -> None:
        if not self.closed:
            try:
                self._source.close()
            finally:
                super().close()


def _validate_nonempty_string(value: str, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


def write_csv_partition(
    csv_path: str | Path,
    partition_dir: str | Path,
    run_id: str,
    region_id: str,
    *,
    collected_at: str,
    source_file: str,
    expected_source_sha256: str,
    allow_empty: bool = False,
) -> dict[str, Any]:
    """Build and atomically publish one partition without a central payload DB.

    The caller supplies collected_at and source_file from durable run intent so
    a retry can reproduce byte-identical SQLite output. CSV bytes are hashed in
    the same streaming pass that parses them. Exact duplicate observations keep
    their first source_row; conflicting duplicate identities abort publication.
    """
    source = Path(csv_path)
    if not source.is_file() or source.is_symlink():
        raise FileNotFoundError(f"CSV source is missing or is a symlink: {source}")
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("run_id must be a non-empty string")
    canonical_region = canonical_region_id(region_id)
    collected_at = _validate_nonempty_string(collected_at, "collected_at")
    source_file = _validate_nonempty_string(source_file, "source_file")
    if type(allow_empty) is not bool:
        raise ValueError("allow_empty must be boolean")
    if (
        not isinstance(expected_source_sha256, str)
        or _SHA256_RE.fullmatch(expected_source_sha256) is None
    ):
        raise ValueError(
            "expected_source_sha256 is required and must be 64 lowercase hexadecimal characters"
        )

    root = Path(partition_dir)
    if root.exists() and (root.is_symlink() or not root.is_dir()):
        raise ValueError("partition_dir must be a real directory, not a symlink")
    root.mkdir(parents=True, exist_ok=True)

    filename = _partition_filename(run_id)
    destination = root / filename
    if destination.is_symlink():
        raise RuntimeError(f"Refusing symlinked partition destination: {destination}")

    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{filename}.", suffix=".tmp", dir=root
    )
    os.close(fd)
    temporary = Path(temporary_name)
    digest = hashlib.sha256()
    rows_written = 0
    skipped_rows = 0

    try:
        target = sqlite3.connect(temporary)
        try:
            target.execute("PRAGMA journal_mode=DELETE")
            target.execute("PRAGMA synchronous=FULL")
            target.executescript(PARTITION_SCHEMA)
            target.execute("BEGIN IMMEDIATE")

            with source.open("rb") as binary_source:
                raw_reader = _HashingRawReader(binary_source, digest)
                buffered = io.BufferedReader(raw_reader)
                text_reader = io.TextIOWrapper(
                    buffered, encoding="utf-8-sig", newline=""
                )
                try:
                    reader = csv.DictReader(text_reader, delimiter=";")
                    if not reader.fieldnames or not _REQUIRED_HEADERS.issubset(
                        set(reader.fieldnames)
                    ):
                        raise ValueError(
                            "CSV headers do not match the Wordstat export format. "
                            f"Expected: {', '.join(sorted(_REQUIRED_HEADERS))}"
                        )

                    for source_row, row in enumerate(reader, start=2):
                        base_phrase = " ".join(
                            (row.get("Базовый запрос") or "").split()
                        )
                        query = " ".join(
                            (row.get("Поисковая фраза") or "").split()
                        )
                        if not base_phrase or not query:
                            skipped_rows += 1
                            continue
                        try:
                            impressions = parse_count(
                                row.get("Количество показов (в месяц)", "")
                            )
                        except ValueError:
                            skipped_rows += 1
                            continue

                        normalized = normalize_query(query)
                        keyword_id = keyword_id_for(normalized)
                        observation_id = str(uuid.uuid5(
                            NAMESPACE,
                            f"{run_id}|{base_phrase.casefold()}|"
                            f"{normalized}|{canonical_region}",
                        ))
                        prior = target.execute(
                            """SELECT keyword_id, base_phrase, region_id, impressions
                               FROM keyword_observations WHERE observation_id=?""",
                            (observation_id,),
                        ).fetchone()
                        if prior is not None:
                            same = (
                                prior[0] == keyword_id
                                and prior[1].casefold() == base_phrase.casefold()
                                and prior[2] == canonical_region
                                and prior[3] == impressions
                            )
                            if not same:
                                raise ValueError(
                                    "CSV contains conflicting values for one "
                                    f"observation identity: {observation_id}"
                                )
                            # Preserve the first source row for exact duplicates.
                            continue

                        target.execute(
                            """INSERT INTO keyword_observations(
                                   observation_id, keyword_id, run_id, base_phrase,
                                   region_id, impressions, collected_at,
                                   source_file, source_row
                               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                            (
                                observation_id, keyword_id, run_id, base_phrase,
                                canonical_region, impressions, collected_at,
                                source_file, source_row,
                            ),
                        )
                        rows_written += 1
                finally:
                    text_reader.close()

            source_digest = digest.hexdigest()
            if source_digest != expected_source_sha256:
                raise RuntimeError(
                    "CSV source changed or differs from durable intent: "
                    f"{source_digest} != {expected_source_sha256}"
                )
            if rows_written == 0 and (not allow_empty or skipped_rows > 0):
                raise ValueError("CSV contains no valid Wordstat observations")

            actual_count = target.execute(
                "SELECT COUNT(*) FROM keyword_observations"
            ).fetchone()[0]
            if actual_count != rows_written:
                raise RuntimeError(
                    f"partition row count mismatch: {actual_count} != {rows_written}"
                )
            target.commit()
            integrity = target.execute("PRAGMA integrity_check").fetchone()
            if integrity is None or integrity[0] != "ok":
                raise RuntimeError(
                    "partition integrity_check failed: "
                    + (str(integrity[0]) if integrity else "no result")
                )
        finally:
            target.close()

        partition_digest = _sha256(temporary)
        lock = sqlite3.connect(
            root / ".partition-manifest.lock.sqlite", timeout=60,
        )
        reused_existing = False
        try:
            lock.execute("BEGIN IMMEDIATE")
            if destination.exists():
                if destination.is_symlink() or not destination.is_file():
                    raise RuntimeError(
                        "existing partition destination is not a regular file"
                    )
                if _sha256(destination) != partition_digest:
                    raise RuntimeError(
                        "Refusing to overwrite an existing partition with different bytes"
                    )
                reused_existing = True
                temporary.unlink()
            else:
                os.replace(temporary, destination)
                # Persist the directory entry as well as the SQLite file
                # before reporting publication success.
                directory_fd = os.open(root, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            lock.commit()
        except Exception:
            lock.rollback()
            raise
        finally:
            lock.close()

        return {
            "run_id": run_id,
            "file": filename,
            "rows": rows_written,
            "sha256": partition_digest,
            "schema_version": 1,
            "source_sha256": source_digest,
            "region_id": canonical_region,
            "collected_at": collected_at,
            "source_file": source_file,
            "skipped_rows": skipped_rows,
            "reused_existing": reused_existing,
        }
    except Exception:
        temporary.unlink(missing_ok=True)
        raise



def restore_first_csv_partition(
    partition_dir: str | Path,
    run_id: str,
    region_id: str,
    repo: str,
    *,
    collected_at: str,
    source_file: str,
    expected_source_sha256: str,
    runner: Callable = subprocess.run,
) -> dict[str, Any] | None:
    """Restore a complete existing Release before any CSV processing.

    Returns None only when the Release is authoritatively absent. If a Release
    exists but has a partial asset set, malformed metadata, or a provenance
    mismatch, this function raises and deliberately does not fall back to
    collection or local CSV rebuilding.
    """
    from scripts.storage.github_release_store import (
        download_partition,
        partition_release_exists,
        upload_partition,
    )
    from scripts.storage.partitioned_wordstat import _load_manifest

    release_exists = partition_release_exists(repo, run_id, runner=runner)

    root = Path(partition_dir)
    if root.exists() and (root.is_symlink() or not root.is_dir()):
        raise RuntimeError("partition_dir must be a real directory")
    root.mkdir(parents=True, exist_ok=True)
    expected_region = canonical_region_id(region_id)
    filename = _partition_filename(run_id)
    local_partition = root / filename
    if local_partition.exists():
        if local_partition.is_symlink() or not local_partition.is_file():
            raise RuntimeError("existing local partition is unsafe")
        manifest = _load_manifest(root / "manifest.json")
        entries = [item for item in manifest["partitions"] if item["run_id"] == run_id]
        if len(entries) != 1:
            raise RuntimeError("existing local partition lacks one authoritative manifest entry")
        local_entry = entries[0]
        if any(local_entry.get(key) != value for key, value in {
            "file": filename,
            "source_sha256": expected_source_sha256,
            "region_id": expected_region,
            "collected_at": collected_at,
            "source_file": source_file,
        }.items()):
            raise RuntimeError("existing local partition manifest differs from durable intent")
        if manifest["schema_version"] == 3 and local_entry.get("provenance_version", 2) != 2:
            raise RuntimeError("existing local partition does not have complete provenance")
        local_metadata = {
            "run_id": run_id,
            "file": filename,
            "rows": local_entry["rows"],
            "sha256": local_entry["sha256"],
            "schema_version": 1,
            "source_sha256": local_entry["source_sha256"],
            "region_id": local_entry["region_id"],
            "collected_at": local_entry["collected_at"],
            "source_file": local_entry["source_file"],
            "skipped_rows": local_entry["skipped_rows"],
        }
        # Revalidate the local bytes, SQLite contents, and manifest binding
        # before trusting them to repair a partially published Release.
        register_streaming_partition_manifest(root, local_metadata)
        # If local publication completed but the Release did not yet exist,
        # reuse these verified bytes rather than rebuilding SQLite. The caller
        # can now resume the remote upload from this exact partition.
        if not release_exists:
            return {
                "partition": local_metadata,
                "release_manifest": None,
                "status": "resumed_local_partition",
            }
        # upload_partition verifies every existing remote asset before adding
        # a missing one, so this repairs a one-asset crash without recollection.
        release_manifest = upload_partition(
            repo,
            run_id,
            local_partition,
            runner=runner,
            source_sha256=local_metadata["source_sha256"],
            provenance={
                "rows": local_metadata["rows"],
                "region_id": local_metadata["region_id"],
                "collected_at": local_metadata["collected_at"],
                "source_file": local_metadata["source_file"],
                "skipped_rows": local_metadata["skipped_rows"],
            },
        )
        return {
            "partition": local_metadata,
            "release_manifest": release_manifest,
            "status": "resumed_existing_release",
        }

    if not release_exists:
        return None

    downloaded, metadata = download_partition(
        repo, run_id, root, runner=runner, return_manifest=True,
    )
    expected = {
        "schema_version": 3,
        "run_id": run_id,
        "file": _partition_filename(run_id),
        "sha256": None,
        "source_sha256": expected_source_sha256,
        "region_id": expected_region,
        "collected_at": collected_at,
        "source_file": source_file,
    }
    if any(metadata.get(key) != value for key, value in expected.items() if value is not None):
        raise RuntimeError("existing Release provenance differs from durable task intent")
    if (isinstance(metadata.get("rows"), bool)
            or not isinstance(metadata.get("rows"), int) or metadata["rows"] < 0
            or isinstance(metadata.get("skipped_rows"), bool)
            or not isinstance(metadata.get("skipped_rows"), int)
            or metadata["skipped_rows"] < 0
            or (metadata["rows"] == 0 and metadata["skipped_rows"] != 0)):
        raise RuntimeError("existing Release contains invalid row/skipped-row provenance")
    if downloaded.name != expected["file"]:
        raise RuntimeError("existing Release partition filename differs from durable intent")

    adopted = adopt_run_partition_file(
        downloaded,
        root,
        run_id,
        release_metadata=metadata,
    )
    register_streaming_partition_manifest(root, {
        "run_id": run_id,
        "file": metadata["file"],
        "rows": metadata["rows"],
        "sha256": metadata["sha256"],
        "schema_version": 1,
        "source_sha256": metadata["source_sha256"],
        "region_id": metadata["region_id"],
        "collected_at": metadata["collected_at"],
        "source_file": metadata["source_file"],
        "skipped_rows": metadata["skipped_rows"],
    })
    return {
        "partition": adopted,
        "release_manifest": metadata,
        "status": "restored_existing_release",
    }


def publish_csv_partition(
    csv_path: str | Path,
    partition_dir: str | Path,
    run_id: str,
    region_id: str,
    repo: str,
    *,
    collected_at: str,
    source_file: str,
    expected_source_sha256: str,
    allow_empty: bool = False,
    runner: Callable = subprocess.run,
) -> dict[str, Any]:
    """Build, locally register, then publish/read-back one provenance-bound run.

    The caller must persist the supplied intent fields before invoking this
    function. Each stage is idempotent: if Release publication is interrupted,
    a retry reuses the exact local partition and manifest entry before retrying
    the immutable remote upload.
    """
    restored = restore_first_csv_partition(
        partition_dir,
        run_id,
        region_id,
        repo,
        collected_at=collected_at,
        source_file=source_file,
        expected_source_sha256=expected_source_sha256,
        runner=runner,
    )
    if restored is not None:
        return restored

    metadata = write_csv_partition(
        csv_path,
        partition_dir,
        run_id,
        region_id,
        collected_at=collected_at,
        source_file=source_file,
        expected_source_sha256=expected_source_sha256,
        allow_empty=allow_empty,
    )
    register_streaming_partition_manifest(partition_dir, metadata)

    from scripts.storage.github_release_store import upload_partition

    release_manifest = upload_partition(
        repo,
        run_id,
        Path(partition_dir) / metadata["file"],
        runner=runner,
        source_sha256=metadata["source_sha256"],
        provenance={
            "rows": metadata["rows"],
            "region_id": metadata["region_id"],
            "collected_at": metadata["collected_at"],
            "source_file": metadata["source_file"],
            "skipped_rows": metadata["skipped_rows"],
        },
    )
    expected_release = {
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
    if any(release_manifest.get(key) != value for key, value in expected_release.items()):
        raise RuntimeError("published Release manifest differs from streaming partition intent")
    return {
        "partition": metadata,
        "release_manifest": release_manifest,
        "status": "published_verified",
    }
