"""Transactional replay handlers for semantic-expansion task enqueue events."""
from __future__ import annotations

import json


def _insert_exact(db, sql: str, values: tuple, select_sql: str, select_values: tuple,
                  expected: dict, description: str) -> None:
    db.execute(sql, values)
    row = db.execute(select_sql, select_values).fetchone()
    if row is None or dict(row) != expected:
        raise ValueError(f"{description} conflicts with existing registry state")


def apply_task_enqueue_event(db, event: dict) -> None:
    """Apply a complete enqueue payload and all lineage rows in this event transaction."""
    if event.get("event_type") not in {"tasks_enqueued", "approved_tasks_enqueued"}:
        raise ValueError("unexpected event type for task enqueue")
    payload = event["payload"]
    region_id = str(payload["region_id"])
    keywords = payload["keywords"]
    tasks = payload["tasks"]
    if event.get("precondition", {}).get("region_id") != region_id:
        raise ValueError("enqueue event region precondition does not match payload")
    if not isinstance(keywords, list) or not isinstance(tasks, list) or not tasks:
        raise ValueError("enqueue event must contain keyword and non-empty task arrays")
    task_ids = payload.get("task_ids")
    if not isinstance(task_ids, list) or len(task_ids) != len(set(task_ids)):
        raise ValueError("enqueue event must contain a unique task_ids list")
    if event["event_type"] == "approved_tasks_enqueued":
        depths: dict[int, int] = {}
        for task in tasks:
            depth = int(task["depth"])
            depths[depth] = depths.get(depth, 0) + 1
        if len(tasks) != 89 or depths != {1: 75, 2: 14}:
            raise ValueError("approved enqueue event does not match the approved 89-task depth distribution")

    for item in keywords:
        expected = {
            "keyword_id": item["keyword_id"],
            "normalized_query": item["normalized_query"],
            "display_query": item["display_query"],
            "first_seen_at": item["first_seen_at"],
            "created_at": item["created_at"],
        }
        _insert_exact(
            db,
            """INSERT OR IGNORE INTO keywords(
                   keyword_id, normalized_query, display_query, first_seen_at, created_at
               ) VALUES (?, ?, ?, ?, ?)""",
            tuple(expected.values()),
            """SELECT keyword_id, normalized_query, display_query, first_seen_at, created_at
               FROM keywords WHERE keyword_id=?""",
            (item["keyword_id"],), expected, "enqueue parent keyword",
        )

    seen_tasks: set[str] = set()
    for item in tasks:
        task_id = item["task_id"]
        if task_id in seen_tasks:
            raise ValueError(f"duplicate task in enqueue event: {task_id}")
        seen_tasks.add(task_id)
        if str(item["region_id"]) != region_id:
            raise ValueError("enqueue event mixes regions")
        if item.get("create_task", True):
            expected = {
                "task_id": task_id,
                "keyword_id": item["keyword_id"],
                "region_id": region_id,
                "depth": int(item["depth"]),
                "root_keyword_id": item["root_keyword_id"],
                "status": item.get("status", "pending"),
                "priority": int(item["priority"]),
                "max_impressions": item.get("max_impressions"),
                "source_collection_run_id": item["source_collection_run_id"],
                "created_at": item["created_at"],
                "updated_at": item["updated_at"],
            }
            db.execute(
                """INSERT OR IGNORE INTO semantic_expansion_tasks(
                       task_id, keyword_id, region_id, depth, root_keyword_id, status,
                       priority, max_impressions, source_collection_run_id, created_at, updated_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                tuple(expected.values()),
            )
            row = db.execute(
                """SELECT task_id, keyword_id, region_id, depth, root_keyword_id, status,
                          priority, max_impressions, source_collection_run_id, created_at, updated_at
                   FROM semantic_expansion_tasks WHERE task_id=?""",
                (task_id,),
            ).fetchone()
            if row is None or dict(row) != expected:
                raise ValueError(f"enqueue task conflicts with existing registry state: {task_id}")
        else:
            row = db.execute(
                """SELECT task_id, keyword_id, region_id, depth, root_keyword_id,
                          source_collection_run_id, status, priority, max_impressions
                   FROM semantic_expansion_tasks WHERE task_id=?""",
                (task_id,),
            ).fetchone()
            snapshot = item.get("task_snapshot")
            if row is None:
                if not isinstance(snapshot, dict):
                    raise ValueError(f"lineage-only enqueue has no recovery snapshot: {task_id}")
                if (snapshot.get("task_id") != task_id
                        or snapshot.get("keyword_id") != item["keyword_id"]
                        or str(snapshot.get("region_id")) != region_id):
                    raise ValueError(f"invalid lineage-only task snapshot: {task_id}")
                db.execute(
                    """INSERT INTO semantic_expansion_tasks(
                           task_id, keyword_id, region_id, depth, root_keyword_id, status,
                           priority, max_impressions, source_collection_run_id, attempts,
                           created_at, updated_at, last_error
                       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        snapshot["task_id"], snapshot["keyword_id"], region_id,
                        snapshot["depth"], snapshot["root_keyword_id"], snapshot["status"],
                        snapshot["priority"], snapshot["max_impressions"],
                        snapshot["source_collection_run_id"], snapshot["attempts"],
                        snapshot["created_at"], snapshot["updated_at"], snapshot["last_error"],
                    ),
                )
                row = db.execute(
                    """SELECT task_id, keyword_id, region_id, depth, root_keyword_id,
                              source_collection_run_id, status, priority, max_impressions
                       FROM semantic_expansion_tasks WHERE task_id=?""",
                    (task_id,),
                ).fetchone()
            if (row is None or row["keyword_id"] != item["keyword_id"]
                    or str(row["region_id"]) != region_id
                    or int(row["depth"]) != int(item["depth"])
                    or row["root_keyword_id"] != item["root_keyword_id"]
                    or (snapshot is not None
                        and row["source_collection_run_id"] != snapshot.get("source_collection_run_id"))):
                raise ValueError(f"lineage-only enqueue references conflicting task: {task_id}")

            task_update = item.get("task_update")
            if task_update is not None:
                if (not isinstance(task_update, dict)
                        or set(task_update) != {"priority", "max_impressions"}
                        or type(task_update["priority"]) is not int
                        or type(task_update["max_impressions"]) is not int
                        or task_update["priority"] < 0
                        or task_update["max_impressions"] < 0):
                    raise ValueError(f"invalid task priority refresh payload: {task_id}")
                if row["status"] in {"pending", "queued"}:
                    next_priority = max(int(row["priority"]), task_update["priority"])
                    next_impressions = max(
                        int(row["max_impressions"] or 0),
                        task_update["max_impressions"],
                    )
                    db.execute(
                        """UPDATE semantic_expansion_tasks
                           SET priority=?, max_impressions=?
                           WHERE task_id=? AND status IN ('pending','queued')""",
                        (next_priority, next_impressions, task_id),
                    )

        lineage = item.get("lineage")
        if not isinstance(lineage, list) or not lineage:
            raise ValueError(f"enqueue task has no lineage rows: {task_id}")
        for link in lineage:
            observation_id = link["source_observation_id"]
            legacy_table = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='keyword_observations'"
            ).fetchone()
            catalog_table = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='observation_index'"
            ).fetchone()

            legacy_observation = None
            compact_observation = None
            if legacy_table is not None:
                legacy_observation = db.execute(
                    """SELECT keyword_id, region_id, run_id
                       FROM keyword_observations WHERE observation_id=?""",
                    (observation_id,),
                ).fetchone()
            if catalog_table is not None:
                # Join the partition registry as well: an identity row without
                # a registered partition is not durable provenance.
                compact_observation = db.execute(
                    """SELECT i.keyword_id, i.region_id, i.run_id, i.partition_id,
                              p.storage_locator
                       FROM observation_index i
                       JOIN observation_partitions p
                         ON p.partition_id=i.partition_id AND p.run_id=i.run_id
                       WHERE i.observation_id=?""",
                    (observation_id,),
                ).fetchone()

            expected_provenance = (
                item["keyword_id"], region_id, link["source_run_id"]
            )
            if legacy_table is None and catalog_table is None:
                raise ValueError("compact observation provenance catalog is missing")
            if legacy_table is not None and legacy_observation is None:
                raise ValueError(f"enqueue lineage observation is missing from legacy payload: {task_id}")
            if legacy_observation is not None and tuple(legacy_observation) != expected_provenance:
                raise ValueError(f"enqueue lineage observation does not match task provenance: {task_id}")
            if compact_observation is not None:
                compact_provenance = tuple(compact_observation[:3])
                if (compact_provenance != expected_provenance
                        or not compact_observation["partition_id"]
                        or not compact_observation["storage_locator"]):
                    raise ValueError(f"enqueue lineage compact provenance is invalid: {task_id}")
                if legacy_observation is not None and tuple(legacy_observation) != compact_provenance:
                    raise ValueError(f"enqueue lineage legacy and compact provenance disagree: {task_id}")
            else:
                indexed_row = (
                    db.execute(
                        "SELECT 1 FROM observation_index WHERE observation_id=?",
                        (observation_id,),
                    ).fetchone()
                    if catalog_table is not None else None
                )
                if indexed_row is not None:
                    raise ValueError(f"enqueue lineage compact provenance has no registered partition: {task_id}")
                if legacy_table is None:
                    # After payload retirement the compact catalog is mandatory;
                    # missing identities and unregistered partitions fail closed.
                    raise ValueError(f"enqueue lineage observation is missing from compact catalog: {task_id}")
            if not db.execute(
                "SELECT 1 FROM keywords WHERE keyword_id=?",
                (link["parent_keyword_id"],),
            ).fetchone():
                raise ValueError(f"enqueue lineage parent keyword is missing: {task_id}")
            if not db.execute(
                "SELECT 1 FROM keywords WHERE keyword_id=?",
                (link["root_keyword_id"],),
            ).fetchone():
                raise ValueError(f"enqueue lineage root keyword is missing: {task_id}")
            values = (
                task_id, link["parent_keyword_id"], link["source_observation_id"],
                link["root_keyword_id"], int(link["depth"]), link["source_run_id"],
                link["created_at"],
            )
            db.execute(
                """INSERT OR IGNORE INTO semantic_expansion_lineage(
                       task_id, parent_keyword_id, source_observation_id,
                       root_keyword_id, depth, source_run_id, created_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
                values,
            )
            found = db.execute(
                """SELECT task_id, parent_keyword_id, source_observation_id,
                          root_keyword_id, depth, source_run_id, created_at
                   FROM semantic_expansion_lineage
                   WHERE task_id=? AND parent_keyword_id=?
                     AND source_observation_id IS ? AND root_keyword_id=?""",
                values[:4],
            ).fetchone()
            expected_link = {
                "task_id": task_id,
                "parent_keyword_id": link["parent_keyword_id"],
                "source_observation_id": link["source_observation_id"],
                "root_keyword_id": link["root_keyword_id"],
                "depth": int(link["depth"]),
                "source_run_id": link["source_run_id"],
                "created_at": link["created_at"],
            }
            if found is None or dict(found) != expected_link:
                raise ValueError(f"enqueue lineage conflicts with existing registry state: {task_id}")

    if set(task_ids) != seen_tasks:
        raise ValueError("enqueue event task_ids do not match task payload")
