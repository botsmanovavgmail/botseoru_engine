"""Fail-closed reconciliation of successful task lineage against its durable enqueue journal."""
from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path


_ENQUEUE_TYPES = {"tasks_enqueued", "approved_tasks_enqueued"}
_SUCCESS_OUTCOMES = {"restored", "collected"}


def verify_successful_task_lineage_in_connection(
    db: sqlite3.Connection, events: list[dict],
) -> dict:
    """Verify full journal parity using the caller's already-locked transaction."""
    if not db.in_transaction:
        raise RuntimeError("lineage transaction guard requires an active SQLite transaction")
    expected: dict[str, set[tuple]] = {}
    task_regions: dict[str, str] = {}
    task_keyword_ids: dict[str, str] = {}
    for event in events:
        if event.get("event_type") in _ENQUEUE_TYPES:
            payload = event.get("payload")
            if not isinstance(payload, dict):
                raise RuntimeError("enqueue journal event has an invalid payload")
            region_id = str(payload.get("region_id"))
            tasks = payload.get("tasks")
            if not isinstance(tasks, list):
                raise RuntimeError("enqueue journal event has no task definitions")
            for task in tasks:
                if not isinstance(task, dict):
                    raise RuntimeError("enqueue journal contains an invalid task definition")
                task_id = task.get("task_id")
                lineage = task.get("lineage")
                if not isinstance(task_id, str) or not task_id:
                    raise RuntimeError("enqueue journal contains an invalid task ID")
                previous_region = task_regions.setdefault(task_id, region_id)
                if previous_region != region_id:
                    raise RuntimeError(f"enqueue journal task region changes: {task_id}")
                keyword_id = task.get("keyword_id")
                if not isinstance(keyword_id, str) or not keyword_id:
                    raise RuntimeError(f"enqueue journal task has no keyword identity: {task_id}")
                previous_keyword = task_keyword_ids.setdefault(task_id, keyword_id)
                if previous_keyword != keyword_id:
                    raise RuntimeError(f"enqueue journal task keyword identity changes: {task_id}")
                if not isinstance(lineage, list) or not lineage:
                    raise RuntimeError(f"enqueue journal task has no lineage: {task_id}")
                links = set()
                for link in lineage:
                    if not isinstance(link, dict):
                        raise RuntimeError(f"enqueue journal lineage link is invalid: {task_id}")
                    try:
                        item = (
                            task_id, link["parent_keyword_id"], link["source_observation_id"],
                            link["root_keyword_id"], int(link["depth"]),
                            link["source_run_id"], link["created_at"],
                        )
                    except (KeyError, TypeError, ValueError) as exc:
                        raise RuntimeError(f"enqueue journal lineage link is incomplete: {task_id}") from exc
                    if (type(link.get("depth")) is not int or item[4] < 1
                            or not all(isinstance(value, str) and value for value in
                                       (item[1], item[2], item[3], item[5], item[6]))):
                        raise RuntimeError(f"enqueue journal lineage link has invalid values: {task_id}")
                    links.add(item)
                expected.setdefault(task_id, set()).update(links)
        elif event.get("event_type") == "task_outcome_recorded":
            payload = event.get("payload") or {}
            if payload.get("outcome") in _SUCCESS_OUTCOMES:
                task_id = payload.get("task_id")
                if not isinstance(task_id, str) or not task_id:
                    raise RuntimeError("successful queue event has an invalid task ID")
                if task_id not in expected:
                    raise RuntimeError(
                        f"successful task {task_id} has no durable enqueue lineage definition"
                    )

    successful_ids = {
        event["payload"]["task_id"]
        for event in events
        if event.get("event_type") == "task_outcome_recorded"
        and (event.get("payload") or {}).get("outcome") in _SUCCESS_OUTCOMES
    }
    if not successful_ids:
        return {"status": "verified", "successful_tasks": 0, "lineage_rows": 0}

    tables = {
        row["name"] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
    }
    required = {"semantic_expansion_tasks", "semantic_expansion_lineage"}
    if not required.issubset(tables):
        raise RuntimeError("registry is missing task or lineage tables")
    lineage_fks = db.execute(
        "PRAGMA foreign_key_list(semantic_expansion_lineage)"
    ).fetchall()
    source_fk_targets = {
        row["table"] for row in lineage_fks if row["from"] == "source_observation_id"
    }
    if source_fk_targets == {"observation_index"}:
        observation_tables = ["observation_index"]
        if "keyword_observations" in tables:
            observation_tables.append("keyword_observations")
    elif source_fk_targets == {"keyword_observations"}:
        observation_tables = ["keyword_observations"]
    else:
        raise RuntimeError(
            "lineage source_observation_id has an unsupported or ambiguous foreign-key target"
        )
    if any(table not in tables for table in observation_tables):
        raise RuntimeError("registry is missing a lineage source provenance table")

    total_rows = 0
    for task_id in sorted(successful_ids):
        task = db.execute(
            "SELECT task_id, keyword_id, region_id FROM semantic_expansion_tasks WHERE task_id=?",
            (task_id,),
        ).fetchone()
        if task is None:
            raise RuntimeError(f"successful task is absent from registry: {task_id}")
        if (str(task["region_id"]) != task_regions[task_id]
                or task["keyword_id"] != task_keyword_ids[task_id]):
            raise RuntimeError(f"successful task identity conflicts with enqueue journal: {task_id}")
        actual_rows = db.execute(
            """SELECT task_id, parent_keyword_id, source_observation_id,
                      root_keyword_id, depth, source_run_id, created_at
               FROM semantic_expansion_lineage WHERE task_id=?""", (task_id,),
        ).fetchall()
        actual = {tuple(row) for row in actual_rows}
        if actual != expected[task_id]:
            raise RuntimeError(
                "successful task lineage differs from durable enqueue journal: "
                f"{task_id} (missing={len(expected[task_id] - actual)}, "
                f"extra={len(actual - expected[task_id])})"
            )
        for link in expected[task_id]:
            for observation_table in observation_tables:
                observation = db.execute(
                    f"SELECT keyword_id, region_id, run_id FROM {observation_table} "
                    "WHERE observation_id=?", (link[2],),
                ).fetchone()
                if (observation is None
                        or observation["keyword_id"] != task_keyword_ids[task_id]
                        or str(observation["region_id"]) != task_regions[task_id]
                        or observation["run_id"] != link[5]):
                    raise RuntimeError(
                        "successful task lineage source provenance is missing or conflicting "
                        f"in {observation_table}: {task_id}"
                    )
        total_rows += len(actual_rows)

    violations = db.execute(
        "PRAGMA foreign_key_check(semantic_expansion_lineage)"
    ).fetchall()
    if violations:
        raise RuntimeError(
            f"semantic expansion lineage has {len(violations)} foreign-key violations"
        )
    return {"status": "verified", "successful_tasks": len(successful_ids),
            "lineage_rows": total_rows}


def verify_successful_task_lineage(db_path: str | Path, events: list[dict]) -> dict:
    """Read-only preflight wrapper; final success transitions use the locked helper."""
    supplied_path = Path(db_path)
    if supplied_path.is_symlink():
        raise RuntimeError("registry database path is missing or unsafe")
    path = supplied_path.resolve()
    if not path.is_file():
        raise RuntimeError("registry database path is missing or unsafe")
    uri = f"{path.as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only = ON")
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("BEGIN")
        return verify_successful_task_lineage_in_connection(db, events)
