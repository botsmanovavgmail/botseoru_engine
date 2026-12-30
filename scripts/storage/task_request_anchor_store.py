"""Independent append-only anchors for durable Wordstat request ledgers.

Anchors live in a separate GitHub Release from task request events. Each anchor
commits to one verified task-ledger event and to the preceding anchor for that
task. This detects deletion or rewriting of task-ledger tails while the anchor
release remains available.
"""
from __future__ import annotations

import hashlib
import json
import re
import subprocess
import tempfile
from pathlib import Path

from scripts.storage.github_release_store import _asset_names, _run

_ANCHOR_SCHEMA = 1
_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")
_HASH = re.compile(r"^[0-9a-f]{64}$")


def _digest(payload: dict) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _anchor_tag(task_id: str) -> str:
    if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
        raise ValueError("task_id contains unsupported characters")
    # One independent Release per task prevents the repository-wide 1,000-asset cap.
    suffix = hashlib.sha256(task_id.encode("utf-8")).hexdigest()[:32]
    return f"wordstat-ledger-anchors-{suffix}"


def _anchor_name(task_id: str, sequence: int) -> str:
    if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
        raise ValueError("task_id contains unsupported characters")
    if type(sequence) is not int or sequence < 1:
        raise ValueError("anchor sequence must be a positive integer")
    return f"anchor-{task_id}-{sequence:08d}.json"


def _read_task_anchors(repo: str, task_id: str, runner) -> list[dict]:
    tag = _anchor_tag(task_id)
    names = _asset_names(repo, tag, runner)
    if names is None:
        return []
    if len(names) > 1000:
        raise RuntimeError(f"request anchor Release exceeds the 1,000 asset limit for task {task_id}")
    prefix = f"anchor-{task_id}-"
    selected = sorted(names)
    if any(not re.fullmatch(re.escape(prefix) + r"\d{8}\.json", name) for name in selected):
        raise RuntimeError(f"unexpected asset in request anchor Release for task {task_id}")
    with tempfile.TemporaryDirectory(prefix="wordstat-anchor-read-") as directory:
        root = Path(directory)
        _run(["gh", "release", "download", tag, "--repo", repo, "--dir", str(root)], runner)
        downloaded_names = {path.name for path in root.iterdir() if path.is_file()}
        if downloaded_names != set(selected):
            raise RuntimeError(
                f"request anchor assets changed or were incompletely downloaded for task {task_id}"
            )
        anchors = []
        previous_hash = "0" * 64
        for expected_sequence, name in enumerate(selected, 1):
            if name != _anchor_name(task_id, expected_sequence):
                raise RuntimeError(f"Missing or invalid anchor sequence for task {task_id}")
            try:
                payload = json.loads((root / name).read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise RuntimeError(f"Invalid durable request anchor: {name}") from exc
            required = {"schema_version", "task_id", "sequence", "event_hash", "previous_anchor_hash", "anchor_hash"}
            if (not isinstance(payload, dict) or set(payload) != required
                    or type(payload.get("schema_version")) is not int
                    or payload["schema_version"] != _ANCHOR_SCHEMA
                    or payload.get("task_id") != task_id
                    or type(payload.get("sequence")) is not int
                    or payload["sequence"] != expected_sequence
                    or not isinstance(payload.get("event_hash"), str)
                    or not _HASH.fullmatch(payload["event_hash"])
                    or payload.get("previous_anchor_hash") != previous_hash):
                raise RuntimeError(f"Invalid request anchor chain at sequence {expected_sequence}")
            body = {key: value for key, value in payload.items() if key != "anchor_hash"}
            if payload["anchor_hash"] != _digest(body):
                raise RuntimeError(f"Request anchor checksum mismatch: {name}")
            previous_hash = payload["anchor_hash"]
            anchors.append(payload)
        return anchors


def _upload_anchor(repo: str, payload: dict, runner) -> None:
    name = _anchor_name(payload["task_id"], payload["sequence"])
    tag = _anchor_tag(payload["task_id"])
    with tempfile.TemporaryDirectory(prefix="wordstat-anchor-upload-") as directory:
        root = Path(directory)
        path = root / name
        path.write_text(
            json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        names = _asset_names(repo, tag, runner)
        if names is None:
            _run([
                "gh", "release", "create", tag, "--repo", repo,
                "--title", "Wordstat request ledger anchors",
                "--notes", "Independent append-only-by-policy request ledger anchors.",
            ], runner)
            names = set()
        if name in names:
            verify = root / "existing"
            _run(["gh", "release", "download", tag, "--repo", repo,
                  "--pattern", name, "--dir", str(verify)], runner)
            existing = verify / name
            if not existing.is_file() or existing.read_bytes() != path.read_bytes():
                raise RuntimeError(f"Conflicting durable request anchor: {name}")
            return
        _run(["gh", "release", "upload", tag, str(path), "--repo", repo], runner)
        verify = root / "verify"
        _run(["gh", "release", "download", tag, "--repo", repo,
              "--pattern", name, "--dir", str(verify)], runner)
        uploaded = verify / name
        if not uploaded.is_file() or uploaded.read_bytes() != path.read_bytes():
            raise RuntimeError(f"Request anchor failed read-back verification: {name}")


def record_task_request_anchor(
    repo: str, task_id: str, sequence: int, event_hash: str, runner=None
) -> dict:
    """Append or exactly retry an independently stored task-ledger anchor."""
    _anchor_name(task_id, sequence)
    if not isinstance(event_hash, str) or not _HASH.fullmatch(event_hash):
        raise ValueError("event_hash must be a lowercase SHA-256 digest")
    command_runner = runner or subprocess.run
    anchors = _read_task_anchors(repo, task_id, command_runner)
    if sequence <= len(anchors):
        existing = anchors[sequence - 1]
        if existing["event_hash"] != event_hash:
            raise RuntimeError(f"Conflicting request anchor for {task_id} sequence {sequence}")
        return existing
    if sequence != len(anchors) + 1:
        raise RuntimeError(f"Request anchor sequence gap for task {task_id}")
    if len(anchors) >= 1000:
        raise RuntimeError(
            f"request anchor Release has reached the 1,000 asset limit for task {task_id}"
        )
    previous_hash = anchors[-1]["anchor_hash"] if anchors else "0" * 64
    body = {
        "schema_version": _ANCHOR_SCHEMA,
        "task_id": task_id,
        "sequence": sequence,
        "event_hash": event_hash,
        "previous_anchor_hash": previous_hash,
    }
    payload = {**body, "anchor_hash": _digest(body)}
    _upload_anchor(repo, payload, command_runner)
    verified = _read_task_anchors(repo, task_id, command_runner)
    if len(verified) != sequence or verified[-1] != payload:
        raise RuntimeError(f"Request anchor could not be verified for {task_id}")
    return payload


def verify_task_request_anchor(
    repo: str, task_id: str, sequence: int, event_hash: str, runner=None
) -> dict | None:
    """Require the independent anchor head to match the verified task-ledger head."""
    _anchor_name(task_id, sequence) if sequence else None
    if sequence == 0:
        if event_hash != "0" * 64:
            raise ValueError("empty ledger must use the zero hash")
    elif not isinstance(event_hash, str) or not _HASH.fullmatch(event_hash):
        raise ValueError("event_hash must be a lowercase SHA-256 digest")
    anchors = _read_task_anchors(repo, task_id, runner or subprocess.run)
    if len(anchors) != sequence:
        raise RuntimeError(
            f"Task ledger/anchor sequence mismatch for {task_id}: "
            f"ledger={sequence}, anchors={len(anchors)}"
        )
    if sequence and anchors[-1]["event_hash"] != event_hash:
        raise RuntimeError(f"Task ledger/anchor hash mismatch for {task_id}")
    return anchors[-1] if anchors else None
