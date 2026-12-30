"""Append-before-apply orchestration for semantic expansion queue events."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from scripts.storage.queue_journal_cursor_store import (
    replay_queue_events,
    validate_queue_cursor,
)
from scripts.storage.queue_journal_release_store import append_queue_event, read_queue_events


def append_and_replay_queue_event(
    db_path: str | Path,
    repo: str,
    stream_id: str,
    event_id: str,
    event_type: str,
    payload: dict,
    precondition: dict,
    apply_event: Callable,
    runner=None,
    transaction_guard: Callable | None = None,
) -> dict:
    """Validate local/remote state, durably append, then replay through SQLite.

    The local cursor is checked against the verified remote stream before
    publication. A stale or divergent local registry therefore cannot cause
    the service to extend an incompatible remote journal.
    """
    kwargs = {} if runner is None else {"runner": runner}
    before = read_queue_events(repo, stream_id, **kwargs)
    validate_queue_cursor(db_path, stream_id, before)
    matches = [event for event in before if event["event_id"] == event_id]
    if len(matches) > 1:
        raise RuntimeError(f"duplicate queue journal event id: {event_id}")
    recorded_at = (
        matches[0]["recorded_at"] if matches else
        datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    )
    append_queue_event(
        repo, stream_id, event_id, event_type, recorded_at,
        payload, precondition, **kwargs,
    )
    events = read_queue_events(repo, stream_id, **kwargs)
    return replay_queue_events(
        db_path, stream_id, events, apply_event,
        transaction_guard=transaction_guard,
    )
