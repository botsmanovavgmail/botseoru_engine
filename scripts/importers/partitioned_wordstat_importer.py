"""Orchestrate the durable, retryable publication of one Wordstat run.

This module deliberately owns ordering, not CSV/SQLite semantics. The injected
callbacks prepare registry rows, export a verified partition, publish it,
register its identities, and finalize the run. Production wiring is separate.
"""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any, Callable, Mapping


_REQUIRED_PARTITION_FIELDS = {
    "run_id", "file", "rows", "sha256", "schema_version",
}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _validate_partition(run_id: str, partition: Mapping[str, Any]) -> dict:
    if not isinstance(partition, Mapping):
        raise TypeError("export_partition must return a mapping")
    missing = _REQUIRED_PARTITION_FIELDS - set(partition)
    if missing:
        raise ValueError("partition metadata is missing: " + ", ".join(sorted(missing)))
    entry = dict(partition)
    if entry["run_id"] != run_id:
        raise ValueError("exported partition run_id does not match requested run")
    if not isinstance(entry["file"], str) or not entry["file"]:
        raise ValueError("partition file must be a non-empty filename")
    if Path(entry["file"]).name != entry["file"]:
        raise ValueError("partition file must be a plain filename")
    if type(entry["rows"]) is not int or entry["rows"] < 0:
        raise ValueError("partition rows must be a non-negative integer")
    if type(entry["schema_version"]) is not int or entry["schema_version"] < 1:
        raise ValueError("partition schema_version must be a positive integer")
    digest = entry["sha256"]
    if not isinstance(digest, str) or len(digest) != 64:
        raise ValueError("partition sha256 must be a 64-character digest")
    try:
        int(digest, 16)
    except ValueError as exc:
        raise ValueError("partition sha256 must be hexadecimal") from exc
    return entry


def publish_partitioned_import(
    csv_path: str | Path,
    run_id: str,
    *,
    prepare_registry: Callable[[Path, str, str], Any],
    export_partition: Callable[[str], Mapping[str, Any]],
    upload_partition: Callable[[str, Path], Mapping[str, Any]],
    verify_remote: Callable[[str, Path, Mapping[str, Any]], Any],
    register_catalog: Callable[[str, Mapping[str, Any], Mapping[str, Any]], Any],
    verify_catalog: Callable[[str, Mapping[str, Any], Mapping[str, Any]], Any],
    finalize_run: Callable[[str, str, Mapping[str, Any]], Any],
) -> dict:
    """Prepare, publish, catalogue and only then finalize one collection run.

    Exact retries are delegated to idempotent callbacks. prepare_registry
    must reject a different CSV digest for an existing run ID and preserve
    already-prepared row values. upload_partition and register_catalog must
    accept only exact retries. No later callback runs if verification fails.
    """
    source = Path(csv_path)
    if not source.is_file():
        raise FileNotFoundError(source)
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("run_id must be a non-empty string")

    source_digest = _sha256(source)

    # New partition-aware runs must remain in running state at this point.
    prepare_registry(source, run_id, source_digest)

    exported = dict(export_partition(run_id))
    entry = _validate_partition(run_id, exported)
    partition_path = Path(exported.get("path", ""))
    if not partition_path.is_file():
        raise FileNotFoundError(
            f"export_partition returned a missing partition path: {partition_path}"
        )
    local_digest = _sha256(partition_path)
    if local_digest != entry["sha256"]:
        raise ValueError("exported partition file does not match its manifest SHA-256")
    if partition_path.name != entry["file"]:
        raise ValueError("exported partition path does not match manifest filename")

    uploaded = upload_partition(run_id, partition_path)
    if not isinstance(uploaded, Mapping):
        raise TypeError("upload_partition must return a manifest mapping")
    remote_manifest = dict(uploaded)
    if (remote_manifest.get("run_id") != run_id
            or remote_manifest.get("sha256") != entry["sha256"]
            or remote_manifest.get("file") != entry["file"]):
        raise ValueError("remote upload manifest does not identify the exported partition")

    # A CLI success code is not proof: this callback must read remote bytes back.
    verify_remote(run_id, partition_path, remote_manifest)

    register_catalog(run_id, entry, remote_manifest)
    verify_catalog(run_id, entry, remote_manifest)

    # The only success transition is deliberately last.
    finalize_run(run_id, source_digest, entry)
    return {
        "run_id": run_id,
        "source_sha256": source_digest,
        "partition": entry,
        "remote_manifest": remote_manifest,
        "status": "succeeded",
    }
