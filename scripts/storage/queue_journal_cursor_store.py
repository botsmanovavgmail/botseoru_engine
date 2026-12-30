"""Transactional SQLite cursor and replay primitive for semantic queue journal streams."""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Callable

from common.database import connect
from scripts.storage.queue_journal_schema import verify_queue_event_chain

_ZERO_HASH = "0" * 64


def ensure_cursor_schema(db_path: str | Path) -> None:
    with connect(db_path) as db:
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS semantic_expansion_queue_journal_cursors (
                stream_id TEXT PRIMARY KEY,
                sequence INTEGER NOT NULL CHECK(sequence >= 0),
                event_hash TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )


def get_cursor(db_path: str | Path, stream_id: str) -> dict:
    ensure_cursor_schema(db_path)
    with connect(db_path) as db:
        row = db.execute(
            "SELECT stream_id, sequence, event_hash, updated_at "
            "FROM semantic_expansion_queue_journal_cursors WHERE stream_id=?",
            (stream_id,),
        ).fetchone()
    if row is None:
        return {"stream_id": stream_id, "sequence": 0, "event_hash": _ZERO_HASH}
    return dict(row)


def validate_queue_cursor(db_path: str | Path, stream_id: str, events: list[dict]) -> dict:
    """Validate the local cursor against a fully verified remote event prefix.

    This is a read-only preflight: it never rolls the cursor back or applies
    events. Call it before publishing a new event so a stale remote restore
    cannot be extended from an incompatible local state.
    """
    verify_queue_event_chain(events, stream_id=stream_id)
    cursor = get_cursor(db_path, stream_id)
    sequence = int(cursor["sequence"])
    if sequence > len(events):
        raise RuntimeError("SQLite queue journal cursor is ahead of the durable event stream")
    expected_hash = events[sequence - 1]["event_hash"] if sequence else _ZERO_HASH
    if cursor["event_hash"] != expected_hash:
        raise RuntimeError("SQLite queue journal cursor hash does not match durable event stream")
    return cursor


def replay_queue_events(
    db_path: str | Path,
    stream_id: str,
    events: list[dict],
    apply_event: Callable[[sqlite3.Connection, dict], None],
    transaction_guard: Callable[[sqlite3.Connection, list[dict], dict], None] | None = None,
) -> dict:
    """Apply events after the registry cursor, committing each event and cursor atomically.

    apply_event must mutate only the supplied connection and must enforce the
    event's domain preconditions. Any exception rolls back both domain changes
    and cursor advancement for that event.
    """
    cursor = validate_queue_cursor(db_path, stream_id, events)
    sequence = int(cursor["sequence"])

    applied = 0
    for event in events[sequence:]:
        with connect(db_path) as db:
            db.execute("BEGIN IMMEDIATE")
            current = db.execute(
                "SELECT sequence, event_hash FROM semantic_expansion_queue_journal_cursors "
                "WHERE stream_id=?",
                (stream_id,),
            ).fetchone()
            current_sequence = int(current["sequence"]) if current else 0
            current_hash = current["event_hash"] if current else _ZERO_HASH
            if current_sequence != event["sequence"] - 1:
                raise RuntimeError("queue journal cursor changed during replay")
            if current_hash != event["previous_event_hash"]:
                raise RuntimeError("queue journal event does not extend the SQLite cursor")
            if transaction_guard is not None:
                transaction_guard(db, events, event)
            apply_event(db, event)
            db.execute(
                """
                INSERT INTO semantic_expansion_queue_journal_cursors(
                    stream_id, sequence, event_hash, updated_at
                ) VALUES (?, ?, ?, ?)
                ON CONFLICT(stream_id) DO UPDATE SET
                    sequence=excluded.sequence,
                    event_hash=excluded.event_hash,
                    updated_at=excluded.updated_at
                """,
                (stream_id, event["sequence"], event["event_hash"], event["recorded_at"]),
            )
        applied += 1

    final = get_cursor(db_path, stream_id)
    return {**final, "applied_events": applied}
