"""Build a bounded semantic-expansion queue from stored Wordstat observations.

This module only prepares local SQLite tasks. It never calls Yandex APIs.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from contextlib import nullcontext
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))

from common.config import DEFAULT_DB_PATH, DEFAULT_REGION_ID, canonical_region_id  # noqa: E402
from common.database import connect, initialize_database  # noqa: E402
from scripts.planners.semantic_relevance import classify_query  # noqa: E402
from scripts.storage.partitioned_wordstat_compat import use_verified_partitioned_observations  # noqa: E402


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def normalize_query(value: str) -> str:
    return " ".join((value or "").casefold().split())


def keyword_id_for(normalized: str) -> str:
    digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:20]
    return f"KW-{digest}"


def task_id_for(normalized: str, region_id: str) -> str:
    digest = hashlib.sha256(f"{normalized}|{region_id}".encode("utf-8")).hexdigest()[:20]
    return f"EXP-{digest}"


def enqueue_candidates(
    db_path: Path = DEFAULT_DB_PATH,
    region_id: str = DEFAULT_REGION_ID,
    min_impressions: int = 20,
    max_tasks: int = 30,
    source_run_id: str | None = None,
    exclude_phrases: set[str] | None = None,
    apply: bool = False,
    partition_dir: Path | None = None,
) -> dict:
    region_id = canonical_region_id(region_id)
    if min_impressions < 0 or max_tasks < 1:
        raise ValueError("min_impressions must be >= 0 and max_tasks must be >= 1")
    excludes = {normalize_query(item) for item in (exclude_phrases or set())}
    initialize_database(db_path)
    with connect(db_path) as connection:
        reader = (
            use_verified_partitioned_observations(connection, partition_dir)
            if partition_dir is not None else nullcontext(connection)
        )
        with reader:
            if not source_run_id:
                latest = connection.execute(
                    "SELECT run_id FROM keyword_observations WHERE region_id = ? "
                    "ORDER BY collected_at DESC, run_id DESC LIMIT 1",
                    (str(region_id),),
                ).fetchone()
                source_run_id = latest["run_id"] if latest else None

            sql = """
                SELECT o.observation_id, o.keyword_id, o.run_id, o.base_phrase,
                       o.impressions, k.normalized_query, k.display_query
                FROM keyword_observations o
                JOIN keywords k ON k.keyword_id = o.keyword_id
                WHERE o.region_id = ? AND o.impressions >= ?
            """
            params: list[object] = [str(region_id), min_impressions]
            if source_run_id:
                sql += " AND o.run_id = ?"
                params.append(source_run_id)
            sql += " ORDER BY o.impressions DESC, o.collected_at DESC, o.observation_id"
            rows = connection.execute(sql, params).fetchall()

        created = 0
        linked = 0
        skipped = 0
        irrelevant_count = 0
        uncertain_count = 0
        brand_count = 0
        service_count = 0
        equipment_count = 0
        preview = []
        uncertain_preview = []
        brand_preview = []
        service_preview = []
        equipment_preview = []
        enqueue_tasks: list[dict] = []
        parent_keyword_specs: dict[str, dict] = {}
        seen_new: set[str] = set()
        timestamp = now_utc()

        # Classify the complete candidate set before applying max_tasks. This
        # prevents high-volume noise from consuming the useful-task allowance.
        relevant_rows = []
        for row in rows:
            normalized = normalize_query(row["normalized_query"])
            parent_normalized = normalize_query(row["base_phrase"])
            if not normalized or not parent_normalized or normalized == parent_normalized or normalized in excludes:
                skipped += 1
                continue
            classification = classify_query(row["display_query"])
            if classification.get("segment") == "brand":
                brand_count += 1
                brand_preview.append({
                    "phrase": row["display_query"],
                    "impressions": int(row["impressions"]),
                    "parent_phrase": row["base_phrase"],
                    **classification,
                })
                continue
            if classification.get("segment") == "service":
                service_count += 1
                service_preview.append({
                    "phrase": row["display_query"],
                    "impressions": int(row["impressions"]),
                    "parent_phrase": row["base_phrase"],
                    **classification,
                })
                continue
            if classification.get("segment") == "equipment":
                equipment_count += 1
                equipment_preview.append({
                    "phrase": row["display_query"],
                    "impressions": int(row["impressions"]),
                    "parent_phrase": row["base_phrase"],
                    **classification,
                })
                continue
            if classification["relevance"] == "irrelevant":
                irrelevant_count += 1
                continue
            if classification["relevance"] == "uncertain":
                uncertain_count += 1
                uncertain_preview.append({
                    "phrase": row["display_query"],
                    "impressions": int(row["impressions"]),
                    "parent_phrase": row["base_phrase"],
                    **classification,
                })
                continue
            relevant_rows.append((row, classification))

        for row, classification in relevant_rows:
            normalized = normalize_query(row["normalized_query"])
            parent_normalized = normalize_query(row["base_phrase"])
            parent_keyword_row = connection.execute(
                "SELECT keyword_id FROM keywords WHERE normalized_query=?",
                (parent_normalized,),
            ).fetchone()
            parent_id = parent_keyword_row["keyword_id"] if parent_keyword_row else keyword_id_for(parent_normalized)
            existing_parent = connection.execute(
                "SELECT root_keyword_id, depth, status FROM semantic_expansion_tasks "
                "WHERE keyword_id = ? AND region_id = ?",
                (parent_id, str(region_id)),
            ).fetchone()
            if existing_parent:
                # A child observation may be present before its parent task has
                # reached a durable collected outcome. Do not assign deeper
                # lineage from a merely pending/running/failed parent.
                if existing_parent["status"] != "collected":
                    skipped += 1
                    continue
                root_id = existing_parent["root_keyword_id"]
                depth = int(existing_parent["depth"]) + 1
            else:
                root_id = parent_id
                depth = 1

            task_id = task_id_for(normalized, str(region_id))
            existing_task = connection.execute(
                "SELECT task_id, keyword_id, region_id, depth, root_keyword_id, status, priority, "
                "max_impressions, source_collection_run_id, attempts, created_at, updated_at, last_error "
                "FROM semantic_expansion_tasks WHERE keyword_id = ? AND region_id = ?",
                (row["keyword_id"], str(region_id)),
            ).fetchone()
            if existing_task is not None:
                task_id = existing_task["task_id"]
            is_new = existing_task is None and task_id not in seen_new
            if is_new and created >= max_tasks:
                continue
            if is_new:
                seen_new.add(task_id)
                created += 1

            preview.append({
                "phrase": row["display_query"],
                "impressions": int(row["impressions"]),
                "parent_phrase": row["base_phrase"],
                "depth": depth,
                "task_id": task_id,
                "new_task": is_new,
                **classification,
            })

            if not apply:
                continue

            if parent_keyword_row is None:
                parent_keyword_specs.setdefault(parent_id, {
                    "keyword_id": parent_id,
                    "normalized_query": parent_normalized,
                    "display_query": row["base_phrase"],
                    "first_seen_at": timestamp,
                    "created_at": timestamp,
                })
            existing_lineage = connection.execute(
                """SELECT 1 FROM semantic_expansion_lineage
                   WHERE task_id=? AND parent_keyword_id=?
                     AND source_observation_id=? AND root_keyword_id=?""",
                (task_id, parent_id, row["observation_id"], root_id),
            ).fetchone()
            if existing_lineage:
                continue
            lineage = {
                "parent_keyword_id": parent_id,
                "source_observation_id": row["observation_id"],
                "root_keyword_id": root_id,
                "depth": depth,
                "source_run_id": row["run_id"],
                "created_at": timestamp,
            }
            task_spec = next((item for item in enqueue_tasks if item["task_id"] == task_id), None)
            if task_spec is None:
                task_spec = {
                    "task_id": task_id,
                    "keyword_id": row["keyword_id"],
                    "region_id": str(region_id),
                    "depth": depth if is_new else existing_task["depth"],
                    "root_keyword_id": root_id if is_new else existing_task["root_keyword_id"],
                    "status": "pending" if is_new else None,
                    "priority": min(int(row["impressions"]), 2_000_000_000) if is_new else None,
                    "max_impressions": int(row["impressions"]) if is_new else None,
                    "source_collection_run_id": row["run_id"] if is_new else None,
                    "created_at": timestamp if is_new else None,
                    "updated_at": timestamp if is_new else None,
                    "create_task": bool(is_new),
                    "task_snapshot": (
                        {
                            "task_id": existing_task["task_id"],
                            "keyword_id": existing_task["keyword_id"],
                            "region_id": str(existing_task["region_id"]),
                            "depth": existing_task["depth"],
                            "root_keyword_id": existing_task["root_keyword_id"],
                            "status": existing_task["status"],
                            "priority": existing_task["priority"],
                            "max_impressions": existing_task["max_impressions"],
                            "source_collection_run_id": existing_task["source_collection_run_id"],
                            "attempts": existing_task["attempts"],
                            "created_at": existing_task["created_at"],
                            "updated_at": existing_task["updated_at"],
                            "last_error": existing_task["last_error"],
                        } if not is_new and existing_task is not None else None
                    ),
                    "task_update": (
                        {
                            "priority": max(
                                int(existing_task["priority"]),
                                min(int(row["impressions"]), 2_000_000_000),
                            ),
                            "max_impressions": max(
                                int(existing_task["max_impressions"] or 0),
                                int(row["impressions"]),
                            ),
                        }
                        if not is_new and existing_task is not None
                        and existing_task["status"] in {"pending", "queued"}
                        and (
                            int(row["impressions"]) > int(existing_task["max_impressions"] or 0)
                        )
                        else None
                    ),
                    "lineage": [],
                }
                enqueue_tasks.append(task_spec)
            task_spec["lineage"].append(lineage)
            linked += 1


    if apply and enqueue_tasks:
        from scripts.storage.queue_journal_release_store import read_queue_events
        from scripts.storage.queue_journal_service import append_and_replay_queue_event
        identity = {
            "region_id": str(region_id),
            "source_run_id": source_run_id,
            "min_impressions": min_impressions,
            "max_tasks": max_tasks,
            "tasks": [
                {
                    "task_id": item["task_id"],
                    "keyword_id": item["keyword_id"],
                    "depth": item["depth"],
                    "root_keyword_id": item["root_keyword_id"],
                    "create_task": item["create_task"],
                    "task_snapshot": item["task_snapshot"],
                    "task_update": item.get("task_update"),
                    "lineage": sorted(
                        [{
                            "parent_keyword_id": link["parent_keyword_id"],
                            "source_observation_id": link["source_observation_id"],
                            "root_keyword_id": link["root_keyword_id"],
                            "depth": link["depth"],
                            "source_run_id": link["source_run_id"],
                        } for link in item["lineage"]],
                        key=lambda link: link["source_observation_id"],
                    ),
                }
                for item in enqueue_tasks
            ],
        }
        event_id = "tasks-enqueued:" + hashlib.sha256(
            json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        stream_id = f"semantic-expansion-region-{region_id}"
        precondition = {"region_id": str(region_id), "source_run_id": source_run_id}
        payload = {
            "region_id": str(region_id),
            "task_ids": [item["task_id"] for item in enqueue_tasks],
            "keywords": list(parent_keyword_specs.values()),
            "tasks": enqueue_tasks,
        }
        prior = [event for event in read_queue_events("Metallianoru/scripts", stream_id)
                 if event["event_id"] == event_id]
        if len(prior) > 1:
            raise RuntimeError(f"duplicate task enqueue event: {event_id}")
        if prior:
            if prior[0]["event_type"] != "tasks_enqueued" or prior[0]["precondition"] != precondition:
                raise RuntimeError("existing task enqueue event conflicts with current plan")
            payload = prior[0]["payload"]
        from scripts.storage.task_run_catalog import _apply_queue_event
        append_and_replay_queue_event(
            db_path=db_path, repo="Metallianoru/scripts", stream_id=stream_id,
            event_id=event_id, event_type="tasks_enqueued", payload=payload,
            precondition=precondition, apply_event=_apply_queue_event,
        )

    return {
        "mode": "applied" if apply else "dry_run",
        "source_run_id": source_run_id,
        "candidate_rows": len(preview),
        "new_tasks": created,
        "lineage_links": linked if apply else 0,
        "skipped": skipped,
        "irrelevant": irrelevant_count,
        "uncertain": uncertain_count,
        "brands": brand_count,
        "services": service_count,
        "equipment": equipment_count,
        "brand_preview": brand_preview,
        "service_preview": service_preview,
        "equipment_preview": equipment_preview,
        "uncertain_preview": uncertain_preview,
        "preview": preview,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare a bounded Wordstat expansion queue.")
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH))
    parser.add_argument("--partitions", type=Path, help="Complete restored and catalog-verified partition directory.")
    parser.add_argument("--region", default=DEFAULT_REGION_ID)
    parser.add_argument("--min-impressions", type=int, default=20)
    parser.add_argument("--max-tasks", type=int, default=30)
    parser.add_argument("--run-id")
    parser.add_argument("--exclude-file")
    parser.add_argument("--apply", action="store_true", help="Write tasks to SQLite; otherwise preview only.")
    args = parser.parse_args()

    excluded = set()
    if args.exclude_file:
        excluded = {
            line.strip() for line in Path(args.exclude_file).read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        }
    result = enqueue_candidates(
        Path(args.db), args.region, args.min_impressions, args.max_tasks,
        args.run_id, excluded, args.apply, args.partitions,
    )
    print(
        f"Mode: {result['mode']}; source run: {result['source_run_id']}; "
        f"relevant: {result['candidate_rows']}; new tasks: {result['new_tasks']}; "
        f"uncertain: {result['uncertain']}; brands: {result['brands']}; "
        f"services: {result['services']}; equipment: {result['equipment']}; irrelevant: {result['irrelevant']}; "
        f"lineage links: {result['lineage_links']}; skipped: {result['skipped']}"
    )
    for item in result["preview"]:
        print(
            f"[RELEVANT] {item['phrase']} | {item['impressions']} | parent={item['parent_phrase']} "
            f"| depth={item['depth']} | intent={item['intent']} | reason={item['reason']} "
            f"| new={item['new_task']}"
        )
    for item in result["brand_preview"]:
        print(
            f"[BRAND] {item['phrase']} | {item['impressions']} | parent={item['parent_phrase']} "
            f"| reason={item['reason']}"
        )
    for item in result["service_preview"]:
        print(
            f"[SERVICE] {item['phrase']} | {item['impressions']} | parent={item['parent_phrase']} "
            f"| intent={item['intent']} | reason={item['reason']}"
        )
    for item in result["equipment_preview"]:
        print(
            f"[EQUIPMENT] {item['phrase']} | {item['impressions']} | parent={item['parent_phrase']} "
            f"| intent={item['intent']} | reason={item['reason']}"
        )
    for item in result["uncertain_preview"]:
        print(
            f"[REVIEW] {item['phrase']} | {item['impressions']} | parent={item['parent_phrase']} "
            f"| intent={item['intent']} | reason={item['reason']}"
        )


if __name__ == "__main__":
    main()
