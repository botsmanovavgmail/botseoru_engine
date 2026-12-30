"""Versioned, verified snapshots for the mutable central SQLite registry.

Each snapshot is stored in its own GitHub Release. The SQLite file and
manifest are read-back verified first; a separate commit-marker asset is then
uploaded and verified. Restore ignores Releases without a valid marker, so an
interrupted newer publication cannot displace the last committed snapshot.
A missing snapshot is distinct from a failed release-list request.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
import tempfile
from pathlib import Path
from typing import Callable

from scripts.storage.github_release_store import _run, download_partition, upload_partition

_TAG_PREFIX = "wordstat-REGISTRY-"
_SNAPSHOT_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")


def _validate_snapshot_id(snapshot_id: str) -> None:
    if not isinstance(snapshot_id, str) or not _SNAPSHOT_ID.fullmatch(snapshot_id):
        raise ValueError("snapshot_id contains unsupported characters")


def _integrity_check(path: Path) -> None:
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError("registry database must be a non-empty file")
    connection = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True)
    try:
        result = connection.execute("PRAGMA integrity_check").fetchone()
        if result is None or result[0] != "ok":
            raise RuntimeError(f"Registry SQLite integrity_check failed: {result}")
    finally:
        connection.close()


def create_consistent_snapshot(source_db: str | Path, destination: str | Path) -> Path:
    """Use SQLite backup API so committed WAL pages are included consistently."""
    source = Path(source_db)
    target = Path(destination)
    if not source.is_file():
        raise FileNotFoundError(f"Registry database not found: {source}")
    target.parent.mkdir(parents=True, exist_ok=True)

    # A unique same-directory temp avoids collisions between concurrent callers
    # in the same process and keeps the final replace on the same filesystem.
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".snapshot", dir=target.parent
    )
    os.close(descriptor)
    temporary = Path(temporary_name)
    try:
        source_connection = sqlite3.connect(
            f"file:{source.resolve().as_posix()}?mode=ro", uri=True
        )
        try:
            target_connection = sqlite3.connect(temporary)
            try:
                source_connection.backup(target_connection)
                target_connection.commit()
            finally:
                target_connection.close()
        finally:
            source_connection.close()

        _integrity_check(temporary)
        os.replace(temporary, target)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return target


_SNAPSHOT_COMMIT_MARKER = "registry-snapshot.commit.json"


def _sha256_file(path: Path) -> str:
    import hashlib

    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _assert_destination_replace_safe(destination: Path) -> None:
    """Recheck local SQLite replacement hazards immediately before os.replace."""
    if destination.is_symlink():
        raise RuntimeError("Refusing to replace a symlinked registry database")
    if any(
        Path(str(destination) + suffix).exists()
        or Path(str(destination) + suffix).is_symlink()
        for suffix in ("-wal", "-shm", "-journal")
    ):
        raise RuntimeError(
            "Refusing to replace registry database with existing WAL/SHM/JOURNAL sidecars"
        )


def _snapshot_identity(repo: str, tag: str, runner: Callable) -> dict:
    """Read immutable identity components for the selected Release and Git ref."""
    release_raw = _run(["gh", "api", f"repos/{repo}/releases/tags/{tag}"], runner)
    ref_raw = _run(["gh", "api", f"repos/{repo}/git/ref/tags/{tag}"], runner)
    try:
        release = json.loads(release_raw)
        git_ref = json.loads(ref_raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("GitHub returned invalid snapshot identity metadata") from exc
    release_id = release.get("id") if isinstance(release, dict) else None
    release_tag = release.get("tag_name") if isinstance(release, dict) else None
    obj = git_ref.get("object") if isinstance(git_ref, dict) else None
    object_sha = obj.get("sha") if isinstance(obj, dict) else None
    object_type = obj.get("type") if isinstance(obj, dict) else None
    if (isinstance(release_id, bool) or not isinstance(release_id, int) or release_id <= 0
            or release_tag != tag or not isinstance(object_sha, str)
            or not re.fullmatch(r"[0-9a-f]{40}", object_sha)
            or object_type not in {"commit", "tree", "blob", "tag"}):
        raise RuntimeError("GitHub returned incomplete snapshot Release/tag identity")
    return {"release_id": release_id, "tag_name": release_tag,
            "object_sha": object_sha, "object_type": object_type}


def _verify_snapshot_identity(repo: str, tag: str, expected: dict, runner: Callable) -> None:
    actual = _snapshot_identity(repo, tag, runner)
    if actual != expected:
        raise RuntimeError("Registry snapshot Release or Git tag identity changed during restore")


def _snapshot_release_state(repo: str, tag: str, runner: Callable) -> dict:
    raw = _run(
        ["gh", "release", "view", tag, "--repo", repo, "--json", "assets"],
        runner,
    )
    state = json.loads(raw)
    if not isinstance(state, dict) or not isinstance(state.get("assets"), list):
        raise RuntimeError("GitHub returned an invalid registry Release state")
    names = []
    for asset in state["assets"]:
        if not isinstance(asset, dict) or not isinstance(asset.get("name"), str) or not asset["name"]:
            raise RuntimeError("GitHub returned an invalid registry Release asset inventory")
        names.append(asset["name"])
    if len(names) != len(set(names)):
        raise RuntimeError("GitHub returned duplicate registry Release asset names")
    return state


def _registry_catalog_checkpoint(database_path: str | Path) -> dict | None:
    """Return a canonical content checkpoint, or None for a pre-catalog database."""
    import hashlib

    path = Path(database_path)
    connection = sqlite3.connect(
        f"file:{path.resolve().as_posix()}?mode=ro", uri=True
    )
    try:
        table = connection.execute(
            "SELECT type FROM sqlite_master WHERE name = 'observation_partitions'"
        ).fetchone()
        if table is None:
            return None
        if table[0] != "table":
            raise RuntimeError("observation_partitions exists but is not a table")
        columns = {
            row[1] for row in connection.execute(
                "PRAGMA table_info(observation_partitions)"
            ).fetchall()
        }
        required = {
            "partition_id", "run_id", "file_name", "schema_version",
            "row_count", "sha256", "storage_locator",
        }
        if not required.issubset(columns):
            raise RuntimeError("observation_partitions has an invalid schema")
        rows = connection.execute(
            """SELECT partition_id, run_id, file_name, schema_version,
                      row_count, sha256, storage_locator
               FROM observation_partitions ORDER BY run_id"""
        ).fetchall()
    except sqlite3.DatabaseError as exc:
        raise RuntimeError("cannot read observation_partitions checkpoint") from exc
    finally:
        connection.close()

    partitions = []
    run_ids = set()
    partition_ids = set()
    for row in rows:
        partition_id, run_id, file_name, schema_version, row_count, digest, locator = row
        if any(not isinstance(value, str) or not value for value in
               (partition_id, run_id, file_name, locator)):
            raise RuntimeError("partition catalog contains invalid text identity")
        if run_id in run_ids or partition_id in partition_ids:
            raise RuntimeError("partition catalog contains duplicate identities")
        if (isinstance(schema_version, bool) or not isinstance(schema_version, int)
                or schema_version <= 0):
            raise RuntimeError("partition catalog contains invalid schema_version")
        if (isinstance(row_count, bool) or not isinstance(row_count, int)
                or row_count < 0):
            raise RuntimeError("partition catalog contains invalid row_count")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise RuntimeError("partition catalog contains invalid SHA-256")
        run_ids.add(run_id)
        partition_ids.add(partition_id)
        partitions.append({
            "partition_id": partition_id,
            "run_id": run_id,
            "file_name": file_name,
            "schema_version": schema_version,
            "row_count": row_count,
            "sha256": digest,
            "storage_locator": locator,
        })

    canonical = json.dumps(
        {"schema_version": 1, "partitions": partitions},
        sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False,
    ).encode("utf-8")
    return {
        "schema_version": 1,
        "sha256": hashlib.sha256(canonical).hexdigest(),
        "partition_count": len(partitions),
        "run_count": len(run_ids),
    }


def _snapshot_commit_payload(
    snapshot_id: str, manifest: dict, partition_checkpoint: dict | None = None
) -> dict:
    return {
        "schema_version": 2,
        "kind": "verified_registry_snapshot",
        "snapshot_id": snapshot_id,
        "run_id": manifest["run_id"],
        "file": manifest["file"],
        "size_bytes": manifest["size_bytes"],
        "sha256": manifest["sha256"],
        "partition_checkpoint": partition_checkpoint,
    }


def _verify_snapshot_commit_marker(
    repo: str, tag: str, expected: dict, runner: Callable, directory: Path,
    *, allow_legacy: bool = False,
) -> int:
    marker_dir = directory / "marker-readback"
    marker_dir.mkdir()
    _run([
        "gh", "release", "download", tag, "--repo", repo,
        "--pattern", _SNAPSHOT_COMMIT_MARKER, "--dir", str(marker_dir),
    ], runner)
    marker_path = marker_dir / _SNAPSHOT_COMMIT_MARKER
    if not marker_path.is_file():
        raise RuntimeError("Registry snapshot commit marker is missing")
    try:
        actual = json.loads(marker_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise RuntimeError("Registry snapshot commit marker is invalid JSON") from exc
    if allow_legacy and isinstance(actual, dict) and actual.get("schema_version") == 1:
        legacy_expected = {key: value for key, value in expected.items()
                           if key != "partition_checkpoint" and key != "schema_version"}
        legacy_expected["schema_version"] = 1
        if actual == legacy_expected:
            return 1
    if actual != expected:
        raise RuntimeError("Registry snapshot commit marker does not match the verified snapshot")
    return 2


def _publish_registry_snapshot_commit_marker(
    repo: str, snapshot_id: str, manifest: dict, runner: Callable, directory: Path
) -> None:
    tag = f"wordstat-REGISTRY-{snapshot_id}"
    snapshot_path = directory / manifest["file"]
    checkpoint = _registry_catalog_checkpoint(snapshot_path)
    expected = _snapshot_commit_payload(snapshot_id, manifest, checkpoint)
    state = _snapshot_release_state(repo, tag, runner)
    names = {
        asset.get("name") for asset in state["assets"]
        if isinstance(asset, dict) and isinstance(asset.get("name"), str)
    }
    expected_names = {manifest["file"], f"{manifest['file']}.manifest.json", _SNAPSHOT_COMMIT_MARKER}
    if not names.issubset(expected_names):
        raise RuntimeError("Registry snapshot Release contains unexpected assets")

    marker_path = directory / _SNAPSHOT_COMMIT_MARKER
    marker_path.write_text(json.dumps(expected, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    if _SNAPSHOT_COMMIT_MARKER not in names:
        _run([
            "gh", "release", "upload", tag, str(marker_path), "--repo", repo,
        ], runner)

    _verify_snapshot_commit_marker(repo, tag, expected, runner, directory)
    verified_state = _snapshot_release_state(repo, tag, runner)
    verified_names = {
        asset.get("name") for asset in verified_state["assets"]
        if isinstance(asset, dict) and isinstance(asset.get("name"), str)
    }
    if verified_names != expected_names:
        raise RuntimeError("Registry snapshot Release is not fully committed")

    # Re-read the complete remote base pair after marker publication. The
    # marker binds the local snapshot, so verify that the bytes still served
    # by the Release match that exact snapshot before reporting success.
    readback_dir = directory / "committed-base-readback"
    readback = download_partition(
        repo, f"REGISTRY-{snapshot_id}", readback_dir,
        runner=runner, allow_additional_assets=True,
    )
    if (readback.stat().st_size != manifest["size_bytes"]
            or _sha256_file(readback) != manifest["sha256"]):
        raise RuntimeError(
            "Registry snapshot base assets changed after commit-marker publication"
        )


def _verify_registry_snapshot_descends_from_parent(
    parent_database: Path, candidate_database: Path
) -> None:
    """Reject deletion or identity rollback of durable registry rows vs parent."""
    if parent_database.resolve() == candidate_database.resolve():
        return
    parent_uri = parent_database.resolve().as_uri() + "?mode=ro"
    candidate_uri = candidate_database.resolve().as_uri() + "?mode=ro"
    connection = sqlite3.connect(candidate_uri, uri=True)
    try:
        connection.execute("ATTACH DATABASE ? AS parent", (parent_uri,))
        parent_tables = {
            row[0] for row in connection.execute(
                "SELECT name FROM parent.sqlite_master WHERE type='table'"
            )
        }
        candidate_tables = {
            row[0] for row in connection.execute(
                "SELECT name FROM main.sqlite_master WHERE type='table'"
            )
        }

        # These tables are append-only by application policy. A child snapshot
        # may add rows, but it may not silently lose or rewrite parent rows.
        immutable_tables = {
            "keywords",
            "semantic_expansion_lineage",
            "keyword_observations",
            "observation_index",
            "observation_partitions",
            "pipeline_events",
            "schema_migrations",
        }
        for table in sorted(immutable_tables & parent_tables):
            if table not in candidate_tables:
                raise RuntimeError(
                    f"registry snapshot candidate removed parent table: {table}"
                )
            parent_columns = [
                row[1] for row in connection.execute(
                    f'PRAGMA parent.table_info("{table}")'
                )
            ]
            candidate_columns = {
                row[1] for row in connection.execute(
                    f'PRAGMA main.table_info("{table}")'
                )
            }
            if not set(parent_columns).issubset(candidate_columns):
                raise RuntimeError(
                    f"registry snapshot candidate removed parent columns: {table}"
                )
            columns = ", ".join(f'"{column}"' for column in parent_columns)
            missing = connection.execute(
                f'SELECT {columns} FROM parent."{table}" '
                f'EXCEPT SELECT {columns} FROM main."{table}" LIMIT 1'
            ).fetchone()
            if missing is not None:
                raise RuntimeError(
                    f"registry snapshot candidate lost or rewrote parent rows: {table}"
                )

        # Task status/attempt counters and batch outcomes are mutable, but the
        # durable identities and their parent associations must never disappear.
        # API reservations are durable rate-limit history. Their identity
        # and timestamp are immutable, while outcome/status metadata is updated
        # after the external request and must remain mutable.
        if "api_request_log" in parent_tables:
            if "api_request_log" not in candidate_tables:
                raise RuntimeError("registry snapshot candidate removed API request history")
            parent_columns = {
                row[1] for row in connection.execute(
                    'PRAGMA parent.table_info("api_request_log")'
                )
            }
            candidate_columns = {
                row[1] for row in connection.execute(
                    'PRAGMA main.table_info("api_request_log")'
                )
            }
            reservation_columns = {"request_id", "service", "requested_at"}
            if (not reservation_columns.issubset(parent_columns)
                    or not reservation_columns.issubset(candidate_columns)):
                raise RuntimeError("registry API request history schema is incompatible")
            missing = connection.execute(
                "SELECT request_id, service, requested_at FROM parent.api_request_log "
                "EXCEPT SELECT request_id, service, requested_at FROM main.api_request_log LIMIT 1"
            ).fetchone()
            if missing is not None:
                raise RuntimeError(
                    "registry snapshot candidate lost or rewrote an API request reservation: "
                    f"{missing[0]}"
                )

        if "semantic_expansion_tasks" in parent_tables:
            table = "semantic_expansion_tasks"
            if table not in candidate_tables:
                raise RuntimeError("registry snapshot candidate removed parent task table")
            parent_columns = {
                row[1] for row in connection.execute(
                    'PRAGMA parent.table_info("semantic_expansion_tasks")'
                )
            }
            candidate_columns = {
                row[1] for row in connection.execute(
                    'PRAGMA main.table_info("semantic_expansion_tasks")'
                )
            }
            identity_columns = [
                column for column in (
                    "task_id", "keyword_id", "region_id", "depth",
                    "root_keyword_id", "priority", "max_impressions",
                    "source_collection_run_id", "created_at",
                ) if column in parent_columns
            ]
            if (not identity_columns
                    or not parent_columns.issubset(candidate_columns)
                    or not set(identity_columns).issubset(candidate_columns)):
                raise RuntimeError("registry task schema or identity changed incompatibly")
            columns = ", ".join(f'"{column}"' for column in identity_columns)
            missing = connection.execute(
                f'SELECT {columns} FROM parent."{table}" '
                f'EXCEPT SELECT {columns} FROM main."{table}" LIMIT 1'
            ).fetchone()
            if missing is not None:
                raise RuntimeError("registry snapshot candidate lost or rewrote parent task identities")
            if "attempts" in parent_columns:
                regressed_attempts = connection.execute(
                    """SELECT p.task_id
                       FROM parent.semantic_expansion_tasks AS p
                       JOIN main.semantic_expansion_tasks AS c ON c.task_id=p.task_id
                       WHERE COALESCE(c.attempts, 0) < COALESCE(p.attempts, 0)
                       LIMIT 1"""
                ).fetchone()
                if regressed_attempts is not None:
                    raise RuntimeError(
                        "registry snapshot candidate regressed task attempts: "
                        f"{regressed_attempts[0]}"
                    )

        if "pipeline_runs" in parent_tables:
            if "pipeline_runs" not in candidate_tables:
                raise RuntimeError("registry snapshot candidate removed parent pipeline runs")
            missing = connection.execute(
                "SELECT run_id, stage FROM parent.pipeline_runs "
                "EXCEPT SELECT run_id, stage FROM main.pipeline_runs LIMIT 1"
            ).fetchone()
            if missing is not None:
                raise RuntimeError("registry snapshot candidate lost or rewrote parent pipeline runs")

        if "semantic_expansion_batch_tasks" in parent_tables:
            if "semantic_expansion_batch_tasks" not in candidate_tables:
                raise RuntimeError("registry snapshot candidate removed parent batch-task links")
            missing = connection.execute(
                "SELECT batch_run_id, task_id FROM parent.semantic_expansion_batch_tasks "
                "EXCEPT SELECT batch_run_id, task_id FROM main.semantic_expansion_batch_tasks LIMIT 1"
            ).fetchone()
            if missing is not None:
                raise RuntimeError("registry snapshot candidate lost parent batch-task links")

        if "semantic_expansion_queue_journal_cursors" in parent_tables:
            if "semantic_expansion_queue_journal_cursors" not in candidate_tables:
                raise RuntimeError("registry snapshot candidate removed parent queue cursors")
            regressed = connection.execute(
                """SELECT p.stream_id
                   FROM parent.semantic_expansion_queue_journal_cursors AS p
                   LEFT JOIN main.semantic_expansion_queue_journal_cursors AS c
                     ON c.stream_id=p.stream_id
                   WHERE c.stream_id IS NULL OR c.sequence < p.sequence
                      OR (c.sequence = p.sequence AND c.event_hash <> p.event_hash)
                   LIMIT 1"""
            ).fetchone()
            if regressed is not None:
                raise RuntimeError(
                    "registry snapshot candidate regressed a parent queue cursor: "
                    f"{regressed[0]}"
                )
    except sqlite3.Error as exc:
        raise RuntimeError("could not compare candidate registry with its parent snapshot") from exc
    finally:
        try:
            connection.execute("DETACH DATABASE parent")
        except sqlite3.Error:
            pass
        connection.close()


def _verify_publishable_registry_snapshot(
    repo: str, database: Path, runner: Callable
) -> dict:
    """Require a candidate registry to have consumed all represented durable history."""
    from scripts.storage.durable_history_restore_guard import (
        verify_registry_durable_histories,
    )

    history = verify_registry_durable_histories(
        repo, database, runner, require_queue_fully_replayed=True
    )
    if history.get("status") != "verified":
        raise RuntimeError(
            "registry snapshot publication requires verifiable durable histories: "
            f"{history.get('status')!r}"
        )
    if history.get("queue_replay_required") != 0:
        raise RuntimeError("registry snapshot publication blocked by unapplied queue history")
    return history


def _verify_registry_parent_still_current(
    repo: str, expected_parent_snapshot_id: str | None,
    snapshot_id: str, runner: Callable,
) -> None:
    """Narrow the concurrent-publisher race immediately before commit marker."""
    with tempfile.TemporaryDirectory(prefix="wordstat-registry-final-parent-check-") as directory:
        latest = restore_latest_registry(
            repo, Path(directory) / "latest.sqlite", runner=runner
        )
    latest_snapshot_id = latest["snapshot_id"] if latest is not None else None
    if latest_snapshot_id not in (expected_parent_snapshot_id, snapshot_id):
        raise RuntimeError(
            "Registry snapshot parent changed during publication: "
            f"expected={expected_parent_snapshot_id!r}, latest={latest_snapshot_id!r}"
        )


def upload_registry_snapshot(
    repo: str,
    snapshot_id: str,
    database: str | Path,
    runner: Callable = subprocess.run,
    *,
    expected_parent_snapshot_id: str | None = None,
) -> dict:
    """Publish only if the caller's restored parent is still the latest snapshot.

    The check is optimistic, not an atomic distributed compare-and-swap. Official
    writers must remain serialized by the shared workflow concurrency group.
    """
    _validate_snapshot_id(snapshot_id)
    if expected_parent_snapshot_id is not None:
        _validate_snapshot_id(expected_parent_snapshot_id)

    source = Path(database)
    _integrity_check(source)

    # Re-discover and fully verify the current head independently of the
    # mutable source DB. Compare the candidate against that exact parent before
    # allowing any append-only registry history or task identity to disappear.
    with tempfile.TemporaryDirectory(prefix="wordstat-registry-parent-check-") as parent_dir:
        parent_database = Path(parent_dir) / "latest.sqlite"
        latest = restore_latest_registry(repo, parent_database, runner=runner)
        latest_snapshot_id = latest["snapshot_id"] if latest is not None else None
        if latest_snapshot_id not in (expected_parent_snapshot_id, snapshot_id):
            raise RuntimeError(
                "Registry snapshot parent is stale: "
                f"expected={expected_parent_snapshot_id!r}, latest={latest_snapshot_id!r}"
            )
        if latest is not None:
            _verify_registry_snapshot_descends_from_parent(parent_database, source)
    # A valid parent ID alone does not prove that the candidate has replayed
    # every durable event. Verify the candidate itself before it can become a
    # newer committed head; restore remains permissive and reports replay work.
    _verify_publishable_registry_snapshot(repo, source, runner)
    with tempfile.TemporaryDirectory(prefix="wordstat-registry-snapshot-") as directory:
        root = Path(directory)
        snapshot = create_consistent_snapshot(source, root / "seo_pipeline.sqlite")
        manifest = upload_partition(
            repo, f"REGISTRY-{snapshot_id}", snapshot, runner=runner,
            allowed_additional_assets={_SNAPSHOT_COMMIT_MARKER},
        )
        # Base assets are not a committed snapshot yet. Recheck the shared head
        # before publishing the marker so a competing writer that completed
        # during our upload makes this publication fail closed.
        _verify_registry_parent_still_current(
            repo, expected_parent_snapshot_id, snapshot_id, runner
        )
        _publish_registry_snapshot_commit_marker(
            repo, snapshot_id, manifest, runner, root
        )
        return {**manifest, "commit_marker_verified": True}

def restore_latest_registry(
    repo: str,
    destination: str | Path,
    runner: Callable = subprocess.run,
) -> dict | None:
    """Restore newest snapshot with a verified commit marker; skip incomplete Releases."""
    raw = _run(
        ["gh", "api", "--paginate", "--slurp",
         f"repos/{repo}/releases?per_page=100"],
        runner,
    )
    try:
        release_pages = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("GitHub returned an invalid paginated release listing") from exc
    if not isinstance(release_pages, list):
        raise RuntimeError("GitHub paginated release listing must be a JSON array")
    if release_pages and all(isinstance(page, list) for page in release_pages):
        releases = [release for page in release_pages for release in page]
    else:
        releases = release_pages

    candidates = []
    release_tags = set()
    for release in releases:
        if not isinstance(release, dict):
            raise RuntimeError("GitHub release listing contains an invalid entry")
        tag = release.get("tag_name")
        if not isinstance(tag, str) or not tag.startswith(_TAG_PREFIX):
            continue
        if release.get("draft") or release.get("prerelease"):
            continue
        snapshot_id = tag[len(_TAG_PREFIX):]
        _validate_snapshot_id(snapshot_id)
        release_tags.add(tag)
        assets = release.get("assets")
        if not isinstance(assets, list):
            raise RuntimeError(f"Registry Release has no valid asset inventory: {tag}")
        asset_names = set()
        assets_ready = True
        for asset in assets:
            if not isinstance(asset, dict) or not isinstance(asset.get("name"), str) or not asset["name"]:
                raise RuntimeError(f"Registry Release has an invalid asset entry: {tag}")
            if asset["name"] in asset_names:
                raise RuntimeError(f"Registry Release has duplicate asset names: {tag}")
            asset_names.add(asset["name"])
            if asset.get("state") not in (None, "uploaded"):
                assets_ready = False
        # A marker is the publisher's durable assertion that publication
        # completed. Once present, any inventory/state inconsistency is
        # corruption, not an interrupted upload that may be skipped in favor
        # of an older snapshot. Markerless partial uploads remain skippable.
        legacy_names = {"seo_pipeline.sqlite", "seo_pipeline.sqlite.manifest.json"}
        committed_names = legacy_names | {_SNAPSHOT_COMMIT_MARKER}
        has_marker = _SNAPSHOT_COMMIT_MARKER in asset_names
        if has_marker:
            if asset_names != committed_names or not assets_ready:
                raise RuntimeError(
                    f"Committed registry Release is incomplete or has invalid asset state: {tag}"
                )
        elif asset_names != legacy_names or not assets_ready:
            continue
        created_at = release.get("created_at")
        if not isinstance(created_at, str) or not created_at:
            raise RuntimeError(f"Registry release has no created_at timestamp: {tag}")
        release_id = release.get("id")
        if isinstance(release_id, bool) or not isinstance(release_id, int) or release_id <= 0:
            raise RuntimeError(f"Registry Release has no valid immutable ID: {tag}")
        # GitHub timestamps can share second-level precision. The monotonic
        # Release ID breaks ties without falling back to lexical snapshot tags.
        candidates.append((created_at, release_id, tag, snapshot_id, asset_names, has_marker))

    # A Git tag without any corresponding published registry Release indicates
    # deleted or damaged durable metadata; do not silently bootstrap stale state.
    refs_raw = _run(
        ["gh", "api", "--paginate", "--slurp",
         f"repos/{repo}/git/matching-refs/tags/wordstat-REGISTRY-"],
        runner,
    )
    try:
        refs = json.loads(refs_raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("GitHub returned an invalid registry tag listing") from exc
    if not isinstance(refs, list):
        raise RuntimeError("GitHub registry tag listing must be a JSON array")
    if refs and all(isinstance(page, list) for page in refs):
        refs = [ref for page in refs for ref in page]
    tag_names = set()
    for ref in refs:
        if not isinstance(ref, dict) or not isinstance(ref.get("ref"), str):
            raise RuntimeError("GitHub registry tag listing contains an invalid entry")
        name = ref["ref"]
        if not name.startswith("refs/tags/"):
            raise RuntimeError("GitHub returned an unexpected registry tag reference")
        tag_names.add(name[len("refs/tags/"):])
    if tag_names != release_tags:
        missing = sorted(tag_names - release_tags)
        unexpected = sorted(release_tags - tag_names)
        raise RuntimeError(
            "Registry release/tag mismatch; refusing stale bootstrap or restore "
            f"(tags_without_release={missing[:5]}, releases_without_tag={unexpected[:5]})"
        )
    if not candidates:
        return None

    _, listing_release_id, tag, snapshot_id, asset_names, has_marker = max(candidates)
    expected_names = {"seo_pipeline.sqlite", "seo_pipeline.sqlite.manifest.json"}
    if has_marker:
        expected_names.add(_SNAPSHOT_COMMIT_MARKER)
    if asset_names != expected_names:
        raise RuntimeError(f"Registry Release has unexpected assets: {tag}")
    expected_identity = _snapshot_identity(repo, tag, runner)
    if expected_identity["release_id"] != listing_release_id:
        raise RuntimeError("Registry Release identity changed between discovery and restore")

    destination_path = Path(destination)
    destination_path.parent.mkdir(parents=True, exist_ok=True)
    _assert_destination_replace_safe(destination_path)
    with tempfile.TemporaryDirectory(prefix="wordstat-registry-restore-") as directory:
        restored = download_partition(
            repo, f"REGISTRY-{snapshot_id}", directory,
            runner=runner, allow_additional_assets=has_marker,
        )
        _integrity_check(restored)
        checkpoint = _registry_catalog_checkpoint(restored)
        expected_marker = _snapshot_commit_payload(
            snapshot_id,
            {
                "run_id": f"REGISTRY-{snapshot_id}",
                "file": restored.name,
                "size_bytes": restored.stat().st_size,
                "sha256": _sha256_file(restored),
            },
            checkpoint,
        )
        _verify_snapshot_identity(repo, tag, expected_identity, runner)
        release_state = _snapshot_release_state(
            repo, f"wordstat-REGISTRY-{snapshot_id}", runner
        )
        remote_names = {
            asset.get("name") for asset in release_state["assets"]
            if isinstance(asset, dict) and isinstance(asset.get("name"), str)
        }
        if remote_names != expected_names:
            raise RuntimeError("Registry Release asset inventory changed during restore")
        marker_version = 0  # markerless two-asset snapshots are legacy/unbound
        if has_marker:
            marker_version = _verify_snapshot_commit_marker(
                repo, f"wordstat-REGISTRY-{snapshot_id}", expected_marker,
                runner, Path(directory), allow_legacy=True,
            )
        # The registry SQLite and its queue/task histories are separate durable
        # stores. Verify their relationship before replacing the current DB.
        from scripts.storage.durable_history_restore_guard import (
            verify_registry_durable_histories,
        )
        durable_history = verify_registry_durable_histories(repo, restored, runner)
        _verify_snapshot_identity(repo, tag, expected_identity, runner)
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{destination_path.name}.", suffix=".restore",
            dir=destination_path.parent,
        )
        os.close(descriptor)
        temporary = Path(temporary_name)
        try:
            with temporary.open("wb") as stream:
                with restored.open("rb") as source_stream:
                    for chunk in iter(lambda: source_stream.read(1024 * 1024), b""):
                        stream.write(chunk)
                stream.flush()
                os.fsync(stream.fileno())
            _integrity_check(temporary)
            # Last possible remote identity check before the atomic local swap.
            _verify_snapshot_identity(repo, tag, expected_identity, runner)
            # Recheck local SQLite hazards after network calls and immediately
            # before replacement; a WAL/SHM/journal may have appeared meanwhile.
            _assert_destination_replace_safe(destination_path)
            os.replace(temporary, destination_path)
            directory_fd = os.open(destination_path.parent, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except Exception:
            temporary.unlink(missing_ok=True)
            raise
    return {
        "snapshot_id": snapshot_id,
        "tag": tag,
        "database": str(destination_path),
        "database_sha256": _sha256_file(destination_path),
        "snapshot_identity": expected_identity,
        "checkpoint_status": (
            "verified" if marker_version == 2 and checkpoint is not None else "legacy_unbound"
        ),
        "partition_checkpoint": checkpoint,
        "durable_history": durable_history,
    }



def restore_registry_snapshot_by_id(
    repo: str,
    snapshot_id: str,
    destination: str | Path,
    runner: Callable = subprocess.run,
) -> dict:
    """Restore one exact historical, marker-v2 snapshot without changing latest.

    Unlike restore_latest_registry(), this function never selects a head and
    never updates any remote state. It accepts only a fully committed snapshot
    with a v2 marker and a verified partition-catalog checkpoint.
    """
    if not isinstance(repo, str) or repo.count("/") != 1 or any(
        not part for part in repo.split("/")
    ):
        raise ValueError("repo must be an owner/name repository")
    _validate_snapshot_id(snapshot_id)
    tag = f"{_TAG_PREFIX}{snapshot_id}"

    release_raw = _run(
        ["gh", "api", f"repos/{repo}/releases/tags/{tag}"], runner
    )
    try:
        release = json.loads(release_raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("GitHub returned invalid historical Release metadata") from exc
    if not isinstance(release, dict) or release.get("tag_name") != tag:
        raise RuntimeError("requested historical registry Release does not exist")
    if release.get("draft") or release.get("prerelease"):
        raise RuntimeError("historical registry Release is not a published stable Release")
    release_id = release.get("id")
    if isinstance(release_id, bool) or not isinstance(release_id, int) or release_id <= 0:
        raise RuntimeError("historical registry Release has an invalid immutable ID")
    assets = release.get("assets")
    if not isinstance(assets, list):
        raise RuntimeError("historical registry Release has no valid asset inventory")
    names = []
    for asset in assets:
        if not isinstance(asset, dict) or not isinstance(asset.get("name"), str):
            raise RuntimeError("historical registry Release has an invalid asset entry")
        if asset.get("state") not in (None, "uploaded"):
            raise RuntimeError("historical registry Release contains an unready asset")
        names.append(asset["name"])
    expected_names = {
        "seo_pipeline.sqlite",
        "seo_pipeline.sqlite.manifest.json",
        _SNAPSHOT_COMMIT_MARKER,
    }
    if len(names) != len(set(names)) or set(names) != expected_names:
        raise RuntimeError("historical registry Release asset inventory is not exact")

    expected_identity = _snapshot_identity(repo, tag, runner)
    if expected_identity["release_id"] != release_id:
        raise RuntimeError("historical registry Release identity changed during discovery")

    destination_path = Path(destination)
    destination_path.parent.mkdir(parents=True, exist_ok=True)
    _assert_destination_replace_safe(destination_path)
    with tempfile.TemporaryDirectory(prefix="wordstat-registry-historical-restore-") as directory:
        root = Path(directory)
        restored = download_partition(
            repo, f"REGISTRY-{snapshot_id}", root,
            runner=runner, allow_additional_assets=True,
        )
        _integrity_check(restored)
        checkpoint = _registry_catalog_checkpoint(restored)
        if checkpoint is None:
            raise RuntimeError("historical snapshot has no partition-catalog checkpoint")
        manifest = {
            "run_id": f"REGISTRY-{snapshot_id}",
            "file": restored.name,
            "size_bytes": restored.stat().st_size,
            "sha256": _sha256_file(restored),
        }
        expected_marker = _snapshot_commit_payload(snapshot_id, manifest, checkpoint)
        marker_version = _verify_snapshot_commit_marker(
            repo, tag, expected_marker, runner, root, allow_legacy=False,
        )
        if marker_version != 2:
            raise RuntimeError("historical snapshot does not have a verified v2 commit marker")

        from scripts.storage.durable_history_restore_guard import (
            verify_registry_durable_histories,
        )
        durable_history = verify_registry_durable_histories(repo, restored, runner)

        # Recheck remote identity and exact asset inventory after all downloads
        # and validation, immediately before publishing the local copy.
        _verify_snapshot_identity(repo, tag, expected_identity, runner)
        state = _snapshot_release_state(repo, tag, runner)
        remote_names = {
            asset.get("name") for asset in state["assets"]
            if isinstance(asset, dict) and isinstance(asset.get("name"), str)
        }
        if remote_names != expected_names:
            raise RuntimeError("historical registry Release inventory changed during restore")

        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{destination_path.name}.", suffix=".historical-restore",
            dir=destination_path.parent,
        )
        os.close(descriptor)
        temporary = Path(temporary_name)
        try:
            with temporary.open("wb") as stream:
                with restored.open("rb") as source_stream:
                    for chunk in iter(lambda: source_stream.read(1024 * 1024), b""):
                        stream.write(chunk)
                stream.flush()
                os.fsync(stream.fileno())
            _integrity_check(temporary)
            if _sha256_file(temporary) != manifest["sha256"]:
                raise RuntimeError("historical registry copy SHA-256 changed during staging")
            _verify_snapshot_identity(repo, tag, expected_identity, runner)
            _assert_destination_replace_safe(destination_path)
            os.replace(temporary, destination_path)
            directory_fd = os.open(destination_path.parent, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except Exception:
            temporary.unlink(missing_ok=True)
            raise

    return {
        "snapshot_id": snapshot_id,
        "tag": tag,
        "database": str(destination_path),
        "database_sha256": _sha256_file(destination_path),
        "snapshot_identity": expected_identity,
        "checkpoint_status": "verified",
        "partition_checkpoint": checkpoint,
        "durable_history": durable_history,
        "historical_read_only": True,
    }


def verify_historical_run_presence(
    database: str | Path,
    run_id: str,
    *,
    expected_source_sha256: str | None = None,
) -> dict:
    """Prove that a verified historical snapshot contains one finalized run."""
    _validate_snapshot_id(run_id)
    if expected_source_sha256 is not None and (
        not isinstance(expected_source_sha256, str)
        or re.fullmatch(r"[0-9a-f]{64}", expected_source_sha256) is None
    ):
        raise ValueError("expected_source_sha256 must be a lowercase SHA-256 digest")
    path = Path(database)
    if path.is_symlink() or not path.is_file():
        raise RuntimeError("historical registry database is missing or unsafe")
    _integrity_check(path)
    connection = sqlite3.connect(f"file:{path.resolve().as_posix()}?mode=ro", uri=True)
    try:
        run = connection.execute(
            "SELECT stage, status, config_json FROM pipeline_runs WHERE run_id=?",
            (run_id,),
        ).fetchone()
        if run is None or run[0] != "wordstat_collection" or run[1] != "succeeded":
            raise RuntimeError("historical snapshot does not contain a succeeded Wordstat run")
        try:
            config = json.loads(run[2] or "{}")
        except (TypeError, json.JSONDecodeError) as exc:
            raise RuntimeError("historical run configuration is malformed") from exc
        marker = config.get("partitioned_wordstat_import") if isinstance(config, dict) else None
        if not isinstance(marker, dict) or marker.get("state") != "verified":
            raise RuntimeError("historical run lacks a verified partition-first marker")
        source_digest = marker.get("source_sha256")
        partition_digest = marker.get("partition_sha256")
        if (not isinstance(source_digest, str)
                or re.fullmatch(r"[0-9a-f]{64}", source_digest) is None
                or not isinstance(partition_digest, str)
                or re.fullmatch(r"[0-9a-f]{64}", partition_digest) is None):
            raise RuntimeError("historical run provenance or partition digest is malformed")
        if expected_source_sha256 is not None and source_digest != expected_source_sha256:
            raise RuntimeError("historical run source digest does not match the durable task result")
        partition = connection.execute(
            """SELECT row_count, sha256, storage_locator
               FROM observation_partitions WHERE run_id=?""",
            (run_id,),
        ).fetchall()
        if len(partition) != 1:
            raise RuntimeError("historical snapshot lacks exactly one catalog partition for the run")
        row_count, catalog_digest, locator = partition[0]
        if (isinstance(row_count, bool) or not isinstance(row_count, int) or row_count < 0
                or catalog_digest != partition_digest
                or not isinstance(locator, str) or not locator):
            raise RuntimeError("historical run marker and partition catalog disagree")
        if marker.get("row_count") != row_count:
            raise RuntimeError("historical run row count differs from its partition catalog")
        return {
            "run_id": run_id,
            "status": "succeeded",
            "source_sha256": source_digest,
            "partition_sha256": partition_digest,
            "row_count": row_count,
            "storage_locator": locator,
            "verified": True,
        }
    except sqlite3.DatabaseError as exc:
        raise RuntimeError("cannot inspect historical run in registry snapshot") from exc
    finally:
        connection.close()



def verify_registry_snapshot_binding(connection: sqlite3.Connection, repo: str,
                                     binding: dict, runner: Callable = subprocess.run) -> dict:
    """Verify that a corpus restore is bound to the exact verified registry snapshot."""
    if connection.in_transaction:
        raise RuntimeError("registry snapshot binding requires no active transaction")
    if not isinstance(binding, dict) or binding.get("checkpoint_status") != "verified":
        raise RuntimeError("partition corpus restore requires a marker-v2 verified registry snapshot")
    snapshot_id = binding.get("snapshot_id")
    _validate_snapshot_id(snapshot_id)
    tag = f"{_TAG_PREFIX}{snapshot_id}"
    if binding.get("tag") != tag:
        raise RuntimeError("registry snapshot binding tag does not match snapshot_id")
    identity = binding.get("snapshot_identity")
    if (not isinstance(identity, dict) or identity.get("tag_name") != tag
            or isinstance(identity.get("release_id"), bool)
            or not isinstance(identity.get("release_id"), int) or identity["release_id"] <= 0
            or not isinstance(identity.get("object_sha"), str)
            or not re.fullmatch(r"[0-9a-f]{40}", identity["object_sha"])
            or identity.get("object_type") not in {"commit", "tree", "blob", "tag"}):
        raise RuntimeError("registry snapshot binding has an invalid remote identity")
    database = binding.get("database")
    if not isinstance(database, str) or not database:
        raise RuntimeError("registry snapshot binding has no database path")
    supplied_database_path = Path(database)
    if supplied_database_path.is_symlink():
        raise RuntimeError("bound registry database is missing or unsafe")
    database_path = supplied_database_path.resolve()
    if not database_path.is_file():
        raise RuntimeError("bound registry database is missing or unsafe")
    main_rows = [row for row in connection.execute("PRAGMA database_list") if row[1] == "main"]
    if len(main_rows) != 1 or not main_rows[0][2]:
        raise RuntimeError("registry connection is not backed by a durable main database file")
    if Path(main_rows[0][2]).resolve() != database_path:
        raise RuntimeError("registry connection does not refer to the bound snapshot database")
    if binding.get("database_sha256") != _sha256_file(database_path):
        raise RuntimeError("registry database bytes differ from the restored snapshot binding")
    checkpoint = _registry_catalog_checkpoint(database_path)
    if checkpoint is None or checkpoint != binding.get("partition_checkpoint"):
        raise RuntimeError("registry partition catalog differs from the committed snapshot checkpoint")
    _verify_snapshot_identity(repo, tag, identity, runner)
    return {"snapshot_id": snapshot_id, "tag": tag,
            "release_id": identity["release_id"], "partition_checkpoint": checkpoint}


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(
        description="Restore or publish a verified central SQLite registry snapshot."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    restore = subparsers.add_parser("restore")
    restore.add_argument("--repo", required=True)
    restore.add_argument("--database", required=True)
    upload = subparsers.add_parser("upload")
    upload.add_argument("--repo", required=True)
    upload.add_argument("--snapshot-id", required=True)
    upload.add_argument("--database", required=True)
    upload.add_argument(
        "--expected-parent-snapshot-id",
        default="",
        help="Snapshot ID returned by the preceding restore; empty only for bootstrap.",
    )
    args = parser.parse_args()

    if args.command == "restore":
        database = Path(args.database)
        result = restore_latest_registry(args.repo, database)
        if result is None:
            if not database.is_file():
                raise SystemExit(
                    "No registry Release snapshots exist and the bootstrap SQLite database is missing."
                )
            print(json.dumps({
                "status": "bootstrap",
                "database": str(database),
            }, ensure_ascii=False))
        else:
            print(json.dumps({"status": "restored", **result}, ensure_ascii=False))
        return

    result = upload_registry_snapshot(
        args.repo, args.snapshot_id, args.database,
        expected_parent_snapshot_id=args.expected_parent_snapshot_id or None,
    )
    print(json.dumps({"status": "uploaded", **result}, ensure_ascii=False))


if __name__ == "__main__":
    main()
