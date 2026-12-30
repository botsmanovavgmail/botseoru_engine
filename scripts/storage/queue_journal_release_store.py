"""Segmented append-only-by-policy GitHub Release store for semantic queue events."""
from __future__ import annotations

import hashlib
import json
import re
import subprocess
import tempfile
from pathlib import Path
from typing import Callable

from scripts.storage.github_release_store import _asset_names, _run
from scripts.storage.queue_journal_schema import (
    build_queue_event,
    decode_queue_event,
    encode_queue_event,
    verify_queue_event_chain,
)

_SEGMENT_ASSET_LIMIT = 1000
_STREAM_ID = re.compile(r"^semantic-expansion-region-[A-Za-z0-9_.-]{1,80}$")
_TAG = re.compile(r"^wordstat-queue-([0-9a-f]{32})-segment-(\d{6})$")
_ZERO_HASH = "0" * 64


def _stream_key(stream_id: str) -> str:
    if not isinstance(stream_id, str) or not _STREAM_ID.fullmatch(stream_id):
        raise ValueError("invalid queue journal stream_id")
    return hashlib.sha256(stream_id.encode("utf-8")).hexdigest()[:32]


def _tag(stream_id: str, segment: int) -> str:
    if type(segment) is not int or segment < 1 or segment > 999999:
        raise ValueError("segment must be between 1 and 999999")
    return f"wordstat-queue-{_stream_key(stream_id)}-segment-{segment:06d}"


def _asset_name(sequence: int) -> str:
    if type(sequence) is not int or sequence < 1:
        raise ValueError("sequence must be a positive integer")
    return f"event-{sequence:012d}.json"


def _release_listing(repo: str, stream_id: str, runner: Callable) -> dict[int, str]:
    prefix = f"wordstat-queue-{_stream_key(stream_id)}-segment-"
    raw = _run(
        ["gh", "api", "--paginate", "--slurp", f"repos/{repo}/releases?per_page=100"],
        runner,
    )
    try:
        pages = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("invalid paginated queue Release listing") from exc
    if not isinstance(pages, list):
        raise RuntimeError("queue Release listing must be a JSON array")
    releases = [item for page in pages for item in page] if pages and all(
        isinstance(page, list) for page in pages
    ) else pages
    found: dict[int, str] = {}
    for item in releases:
        if not isinstance(item, dict):
            raise RuntimeError("invalid queue Release entry")
        tag = item.get("tag_name")
        if not isinstance(tag, str) or not tag.startswith(prefix):
            continue
        match = _TAG.fullmatch(tag)
        if not match or item.get("draft") or item.get("prerelease"):
            continue
        segment = int(match.group(2))
        if segment in found:
            raise RuntimeError(f"duplicate queue journal segment {segment}")
        found[segment] = tag

    refs_raw = _run(
        ["gh", "api", "--paginate", "--slurp",
         f"repos/{repo}/git/matching-refs/tags/{prefix}"],
        runner,
    )
    try:
        ref_pages = json.loads(refs_raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError("invalid queue tag reference listing") from exc
    if not isinstance(ref_pages, list):
        raise RuntimeError("queue tag reference listing must be a JSON array")
    refs = [item for page in ref_pages for item in page] if ref_pages and all(
        isinstance(page, list) for page in ref_pages
    ) else ref_pages
    ref_tags = set()
    for ref in refs:
        if not isinstance(ref, dict) or not isinstance(ref.get("ref"), str):
            raise RuntimeError("invalid queue tag reference entry")
        value = ref["ref"]
        if not value.startswith("refs/tags/"):
            raise RuntimeError("unexpected queue tag reference")
        ref_tags.add(value[len("refs/tags/"):])
    if ref_tags != set(found.values()):
        raise RuntimeError("queue Release/tag mismatch; refusing to continue")
    return found


def read_queue_events(repo: str, stream_id: str,
                      runner: Callable = subprocess.run) -> list[dict]:
    """Download all published segments and validate one continuous event chain."""
    segments = _release_listing(repo, stream_id, runner)
    if not segments:
        return []
    expected_segments = list(range(1, max(segments) + 1))
    if sorted(segments) != expected_segments:
        raise RuntimeError("queue journal segment gap")
    events: list[dict] = []
    with tempfile.TemporaryDirectory(prefix="queue-journal-read-") as directory:
        root = Path(directory)
        for segment in expected_segments:
            tag = segments[segment]
            asset_names = _asset_names(repo, tag, runner)
            if asset_names is None:
                raise RuntimeError(f"queue journal segment Release disappeared: {tag}")
            if len(asset_names) > _SEGMENT_ASSET_LIMIT:
                raise RuntimeError("queue journal segment exceeds the 1,000 asset limit")
            if any(not re.fullmatch(r"event-\d{12}\.json", name) for name in asset_names):
                raise RuntimeError(f"unexpected asset in queue journal segment: {tag}")
            _run(["gh", "release", "download", tag, "--repo", repo, "--dir",
                  str(root / f"segment-{segment:06d}")], runner)
            folder = root / f"segment-{segment:06d}"
            files = sorted(folder.glob("event-*.json"))
            if {path.name for path in files} != asset_names:
                raise RuntimeError(f"queue journal segment assets could not be fully downloaded: {tag}")
            for path in files:
                try:
                    event = decode_queue_event(path.read_bytes())
                except Exception as exc:
                    raise RuntimeError(f"invalid queue event asset: {path.name}") from exc
                expected_segment = (event["sequence"] - 1) // _SEGMENT_ASSET_LIMIT + 1
                if path.name != _asset_name(event["sequence"]) or expected_segment != segment:
                    raise RuntimeError(f"queue event is stored in the wrong asset/segment: {path.name}")
                events.append(event)
    verify_queue_event_chain(events, stream_id=stream_id)
    for index, event in enumerate(events, 1):
        segment = (index - 1) // _SEGMENT_ASSET_LIMIT + 1
        if event["sequence"] != index or event["sequence"] > segment * _SEGMENT_ASSET_LIMIT:
            raise RuntimeError("queue event sequence does not match segmented asset layout")
    return events


def _publish_event(repo: str, stream_id: str, event: dict, runner: Callable) -> None:
    sequence = event["sequence"]
    segment = (sequence - 1) // _SEGMENT_ASSET_LIMIT + 1
    tag = _tag(stream_id, segment)
    name = _asset_name(sequence)
    payload = encode_queue_event(event)
    with tempfile.TemporaryDirectory(prefix="queue-journal-write-") as directory:
        root = Path(directory)
        path = root / name
        path.write_bytes(payload)
        names = _asset_names(repo, tag, runner)
        if names is None:
            try:
                _run(["gh", "release", "create", tag, "--repo", repo,
                      "--title", f"Semantic expansion queue journal {stream_id} segment {segment}",
                      "--notes", "Append-only-by-policy queue journal segment. Do not edit assets."], runner)
            except subprocess.CalledProcessError:
                # A concurrent writer may have created this deterministic
                # segment tag. Continue only if it is now visible; subsequent
                # asset-level no-clobber/read-back checks remain authoritative.
                names = _asset_names(repo, tag, runner)
                if names is None:
                    raise
            else:
                names = _asset_names(repo, tag, runner)
            if names is None:
                raise RuntimeError("new queue journal segment Release is not visible")
        if len(names) >= _SEGMENT_ASSET_LIMIT and name not in names:
            raise RuntimeError("queue journal segment reached the 1,000 asset limit")
        if name in names:
            verify = root / "existing"
            _run(["gh", "release", "download", tag, "--repo", repo,
                  "--pattern", name, "--dir", str(verify)], runner)
            existing = verify / name
            if not existing.is_file() or existing.read_bytes() != payload:
                raise RuntimeError(f"conflicting queue event asset: {name}")
            return
        # gh release upload does not use --clobber: an occupied name is a race,
        # not permission to replace a previously published event.
        try:
            _run(["gh", "release", "upload", tag, str(path), "--repo", repo], runner)
        except subprocess.CalledProcessError:
            # Another writer may have won the same asset-name race after our
            # inventory read. Reconcile only by downloading the exact asset:
            # byte-identical publication is an idempotent success; any other
            # content is a hard conflict and is never overwritten.
            raced_names = _asset_names(repo, tag, runner)
            if raced_names is None or name not in raced_names:
                raise
            raced = root / "raced"
            _run(["gh", "release", "download", tag, "--repo", repo,
                  "--pattern", name, "--dir", str(raced)], runner)
            existing = raced / name
            if not existing.is_file() or existing.read_bytes() != payload:
                raise RuntimeError(f"conflicting queue event asset: {name}")
            return
        verify = root / "verify"
        _run(["gh", "release", "download", tag, "--repo", repo,
              "--pattern", name, "--dir", str(verify)], runner)
        uploaded = verify / name
        if not uploaded.is_file() or uploaded.read_bytes() != payload:
            raise RuntimeError(f"queue event failed read-back byte verification: {name}")


def append_queue_event(repo: str, stream_id: str, event_id: str, event_type: str,
                       recorded_at: str, payload: dict, precondition: dict,
                       runner: Callable = subprocess.run) -> dict:
    """Append one event; callers must reuse event_id and recorded_at on retry."""
    events = read_queue_events(repo, stream_id, runner)
    prior = [item for item in events if item["event_id"] == event_id]
    if len(prior) > 1:
        raise RuntimeError(f"duplicate queue event id in journal: {event_id}")
    if prior:
        existing = prior[0]
        if (existing["event_type"] != event_type
                or existing["recorded_at"] != recorded_at
                or existing["payload"] != payload
                or existing["precondition"] != precondition):
            raise RuntimeError(f"conflicting queue event retry: {event_id}")
        return existing
    sequence = len(events) + 1
    previous_hash = events[-1]["event_hash"] if events else _ZERO_HASH
    event = build_queue_event(
        stream_id=stream_id,
        sequence=sequence,
        event_id=event_id,
        event_type=event_type,
        recorded_at=recorded_at,
        payload=payload,
        precondition=precondition,
        previous_event_hash=previous_hash,
    )
    # Re-read immediately before publication. This narrows the race window;
    # GitHub's non-clobbering asset creation is the final compare-and-set guard.
    latest = read_queue_events(repo, stream_id, runner)
    if len(latest) != len(events) or (
        latest and latest[-1]["event_hash"] != previous_hash
    ):
        raise RuntimeError("queue journal head changed during append; retry after reconciliation")
    _publish_event(repo, stream_id, event, runner)
    verified = read_queue_events(repo, stream_id, runner)
    if len(verified) != sequence or verified[-1] != event:
        raise RuntimeError("queue event did not become the verified journal head")
    return event
