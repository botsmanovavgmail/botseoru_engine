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



def seed_task_enqueue_journal(db_path, repo, journal, *, region_id="225",
                              source_run_id="SOURCE"):
    """Seed complete durable enqueue definitions for tasks already in a test registry."""
    from common.database import connect
    from scripts.storage.observation_catalog import register_partition
    from scripts.storage.task_run_catalog import _apply_queue_event

    with connect(db_path) as db:
        task_rows = db.execute(
            "SELECT task_id, keyword_id, region_id, depth, root_keyword_id, "
            "source_collection_run_id, created_at, updated_at "
            "FROM semantic_expansion_tasks WHERE region_id=? ORDER BY task_id",
            (str(region_id),),
        ).fetchall()
        if not task_rows:
            return None
        keyword_ids = sorted({row["keyword_id"] for row in task_rows})
        keyword_rows = db.execute(
            f"SELECT keyword_id, normalized_query, display_query, first_seen_at, created_at "
            f"FROM keywords WHERE keyword_id IN ({','.join('?' for _ in keyword_ids)})",
            keyword_ids,
        ).fetchall()
        keywords = [dict(row) for row in keyword_rows]
        observations = []
        task_payloads = []
        observation_records = []
        for row in task_rows:
            observation_id = f"OBS-ENQUEUE-{row['task_id']}"
            keyword = next(item for item in keywords if item["keyword_id"] == row["keyword_id"])
            db.execute(
                "INSERT OR IGNORE INTO keyword_observations("
                "observation_id,keyword_id,run_id,base_phrase,region_id,impressions,collected_at"
                ") VALUES (?,?,?,?,?,1,?)",
                (
                    observation_id, row["keyword_id"], source_run_id,
                    keyword["display_query"], str(region_id),
                    "2026-01-01T00:00:00Z",
                ),
            )
            observations.append(observation_id)
            observation_records.append((observation_id, row["keyword_id"], str(region_id)))
            task_payloads.append({
                "task_id": row["task_id"],
                "keyword_id": row["keyword_id"],
                "region_id": str(region_id),
                "depth": int(row["depth"]),
                "root_keyword_id": row["root_keyword_id"],
                "create_task": False,
                "lineage": [{
                    "parent_keyword_id": row["keyword_id"],
                    "source_observation_id": observation_id,
                    "root_keyword_id": row["root_keyword_id"],
                    "depth": int(row["depth"]),
                    "source_run_id": source_run_id,
                    "created_at": "2026-01-01T00:00:00Z",
                }],
            })
        register_partition(
            db,
            partition_id=f"partition-enqueue-{source_run_id}-{region_id}",
            run_id=source_run_id,
            file_name=f"enqueue-{source_run_id}-{region_id}.sqlite",
            schema_version=1,
            row_count=len(observation_records),
            sha256="a" * 64,
            storage_locator=f"github-release://enqueue-{source_run_id}-{region_id}",
            verified_at="2026-01-01T00:00:00Z",
            observation_records=observation_records,
        )

    stream_id = f"semantic-expansion-region-{region_id}"
    event_id = f"SEED-ENQUEUE-{source_run_id}-{region_id}"
    payload = {
        "region_id": str(region_id),
        "task_ids": [item["task_id"] for item in task_payloads],
        "keywords": keywords,
        "tasks": task_payloads,
    }
    return journal.append(
        db_path=db_path,
        repo=repo,
        stream_id=stream_id,
        event_id=event_id,
        event_type="tasks_enqueued",
        payload=payload,
        precondition={"region_id": str(region_id)},
        apply_event=_apply_queue_event,
    )
