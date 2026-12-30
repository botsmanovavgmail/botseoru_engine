from __future__ import annotations

from datetime import datetime, timezone
from scripts.storage.queue_journal_schema import build_queue_event
from scripts.storage.queue_journal_cursor_store import ensure_cursor_schema, replay_queue_events


class LocalQueueJournal:
    """In-memory append-only journal fake that still executes real SQLite handlers."""

    def __init__(self):
        self.events: dict[str, list[dict]] = {}
        self.repositories: list[str] = []

    def append(self, *, db_path, repo, stream_id, event_id, event_type,
               payload, precondition, apply_event, runner=None, transaction_guard=None):
        self.repositories.append(repo)
        stream = self.events.setdefault(stream_id, [])
        existing = [event for event in stream if event["event_id"] == event_id]
        if existing:
            event = existing[0]
            if (event["event_type"] != event_type or event["payload"] != payload
                    or event["precondition"] != precondition):
                raise RuntimeError("conflicting local queue event retry")
            ensure_cursor_schema(db_path)
            return replay_queue_events(
                db_path, stream_id, stream, apply_event,
                transaction_guard=transaction_guard,
            )
        recorded_at = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        event = build_queue_event(
            stream_id=stream_id,
            sequence=len(stream) + 1,
            event_id=event_id,
            event_type=event_type,
            recorded_at=recorded_at,
            payload=payload,
            precondition=precondition,
            previous_event_hash=stream[-1]["event_hash"] if stream else "0" * 64,
        )
        # Model append-before-apply: a failed local transaction does not erase
        # the already durable event from the remote journal.
        stream.append(event)
        ensure_cursor_schema(db_path)
        return replay_queue_events(
            db_path, stream_id, stream, apply_event,
            transaction_guard=transaction_guard,
        )
