"""Owned scratch workspace for isolated partition-backed runtime restores.

This module allocates paths only. It does not restore databases, publish
snapshots, or infer whether a caller's database is disposable.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import tempfile


_MARKER = ".wordstat-runtime-workspace.json"
_PREFIX = "wordstat-runtime-"
_SNAPSHOT_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")


@dataclass(frozen=True)
class RuntimeWorkspace:
    """Paths and unforgeable in-process ownership token for one scratch root."""

    root: Path
    database: Path
    partition_dir: Path
    _token: str
    _root_device: int
    _root_inode: int


def _reject_symlink(path: Path, label: str) -> None:
    if path.is_symlink():
        raise RuntimeError(f"{label} must not be a symlink")


def create_runtime_workspace(parent: str | Path) -> RuntimeWorkspace:
    """Create a unique private scratch root and return disjoint child paths.

    The parent directory must already exist and must not traverse symlinks.
    The caller must keep durable task-result files outside this directory.
    The returned database path is always a new path; this function never
    accepts or replaces an existing worker database.
    """
    supplied_parent = Path(os.path.abspath(Path(parent)))
    current = Path(supplied_parent.anchor)
    for component in supplied_parent.parts[1:]:
        current = current / component
        if current.exists() or current.is_symlink():
            _reject_symlink(current, "workspace parent path component")
    parent_path = supplied_parent.resolve(strict=True)
    if parent_path != lexical_parent:
        raise RuntimeError("workspace parent path must not resolve through aliases or symlinks")
    if not parent_path.is_dir():
        raise NotADirectoryError(parent_path)

    root = Path(tempfile.mkdtemp(prefix=_PREFIX, dir=parent_path))
    try:
        try:
            os.chmod(root, 0o700)
        except OSError:
            # Permission hardening is best-effort on platforms without POSIX modes.
            pass
        token = secrets.token_hex(32)
        database = root / "registry.sqlite"
        partition_dir = root / "partitions"
        marker = root / _MARKER
        marker_payload = {
            "schema_version": 1,
            "token": token,
            "database": database.name,
            "partition_dir": partition_dir.name,
        }
        descriptor = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(marker_payload, stream, sort_keys=True, separators=(",", ":"))
            stream.write("\n")

        root_stat = root.stat(follow_symlinks=False)
        workspace = RuntimeWorkspace(
            root, database, partition_dir, token,
            root_stat.st_dev, root_stat.st_ino,
        )
        validate_runtime_workspace(workspace)
        if database.exists() or database.is_symlink() or partition_dir.exists() or partition_dir.is_symlink():
            raise RuntimeError("new runtime workspace unexpectedly contains data paths")
        return workspace
    except Exception:
        if root.exists() and not root.is_symlink():
            shutil.rmtree(root)
        raise


def validate_runtime_workspace(workspace: RuntimeWorkspace) -> None:
    """Fail closed if workspace ownership, path layout, or symlink state changed."""
    if not isinstance(workspace, RuntimeWorkspace):
        raise TypeError("workspace must be a RuntimeWorkspace returned by this module")
    root = workspace.root
    _reject_symlink(root, "workspace root")
    if not root.is_dir() or root.name.startswith(_PREFIX) is False:
        raise RuntimeError("runtime workspace root is missing or has an invalid name")
    root_stat = root.stat(follow_symlinks=False)
    if (root_stat.st_dev, root_stat.st_ino) != (workspace._root_device, workspace._root_inode):
        raise RuntimeError("runtime workspace root identity changed after allocation")
    resolved_root = root.resolve(strict=True)
    if workspace.database != root / "registry.sqlite":
        raise RuntimeError("runtime database path is outside the owned workspace layout")
    if workspace.partition_dir != root / "partitions":
        raise RuntimeError("runtime partition path is outside the owned workspace layout")
    if workspace.database == workspace.partition_dir or workspace.database in workspace.partition_dir.parents:
        raise RuntimeError("runtime database and partition paths overlap")
    marker = root / _MARKER
    _reject_symlink(marker, "workspace ownership marker")
    if not marker.is_file():
        raise RuntimeError("runtime workspace ownership marker is missing")
    try:
        payload = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("runtime workspace ownership marker is unreadable") from exc
    expected = {
        "schema_version": 1,
        "token": workspace._token,
        "database": "registry.sqlite",
        "partition_dir": "partitions",
    }
    if payload != expected:
        raise RuntimeError("runtime workspace ownership marker does not match this handle")
    if resolved_root != root.absolute():
        raise RuntimeError("runtime workspace path changed after allocation")
    for child in (workspace.database, workspace.partition_dir):
        _reject_symlink(child, "runtime workspace child")
        if child.exists():
            resolved_child = child.resolve(strict=True)
            if resolved_child.parent != resolved_root:
                raise RuntimeError("runtime workspace child escaped its owned root")


def cleanup_runtime_workspace(
    workspace: RuntimeWorkspace,
    *,
    verified_snapshot_id: str | None = None,
    discard_failed: bool = False,
) -> None:
    """Remove only this owned scratch root after verified publish or explicit discard.

    Successful-path cleanup requires the caller to supply the ID of the
    independently verified child registry snapshot. Failed scratch may be
    discarded only with an explicit discard_failed=True decision.
    """
    if (verified_snapshot_id is None) == (not discard_failed):
        raise ValueError(
            "supply verified_snapshot_id after verified publication, or "
            "explicitly set discard_failed=True"
        )
    if verified_snapshot_id is not None and (
        not isinstance(verified_snapshot_id, str)
        or _SNAPSHOT_ID.fullmatch(verified_snapshot_id) is None
    ):
        raise ValueError("verified_snapshot_id is malformed")
    validate_runtime_workspace(workspace)
    root = workspace.root
    if root.is_symlink():
        raise RuntimeError("refusing to remove a symlinked runtime workspace")
    current_stat = root.stat(follow_symlinks=False)
    if (current_stat.st_dev, current_stat.st_ino) != (workspace._root_device, workspace._root_inode):
        raise RuntimeError("runtime workspace root identity changed before cleanup")
    shutil.rmtree(root)
