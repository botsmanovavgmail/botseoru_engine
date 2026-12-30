#!/usr/bin/env python3
"""Validate and optionally enqueue the exact owner-approved semantic candidate list.

No Yandex API calls are made. Default mode is read-only preview.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sqlite3
from collections import Counter
from contextlib import nullcontext
from datetime import datetime, timezone
from pathlib import Path

from common.config import canonical_region_id
from scripts.storage.partitioned_wordstat_compat import use_verified_partitioned_observations


def norm(value: str) -> str:
    return " ".join((value or "").casefold().split())


def keyword_id_for(value: str) -> str:
    return "KW-" + hashlib.sha256(norm(value).encode("utf-8")).hexdigest()[:20]


def task_id_for(value: str, region: str) -> str:
    return "EXP-" + hashlib.sha256(f"{norm(value)}|{region}".encode("utf-8")).hexdigest()[:20]


def split_values(value: str) -> list[str]:
    return [part.strip() for part in (value or "").split(" || ") if part.strip()]


def load_plan(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    # The committed owner-approved 89-row candidate CSV is reconciled against
    # the live SQLite snapshot by the read-only preparation script. Its 112
    # observation rows are collapsed here without losing observation IDs.
    if rows and "source_observation_found" in rows[0]:
        grouped: dict[str, list[dict[str, str]]] = {}
        for source in rows:
            if source.get("source_observation_found") == "yes":
                grouped.setdefault(norm(source["normalized_phrase"]), []).append(source)
        collapsed = []
        for normalized, observations in grouped.items():
            depths = sorted({int(row["proposed_task_depth"]) for row in observations})
            collapsed.append({
                "normalized_phrase": normalized,
                "phrase": observations[0]["phrase"],
                "semantic_class": observations[0]["proposed_class"],
                "selected_task_depth": str(min(depths)),
                "observed_depths": "|".join(str(value) for value in depths),
                "observation_rows": str(len(observations)),
                "observation_ids": " || ".join(row["observation_id"] for row in observations),
                "match_result": "NOT_FOUND",
            })
        rows = collapsed
    if len(rows) != 89:
        raise ValueError(f"Expected exactly 89 approved rows after source reconciliation; got {len(rows)}")
    if len({norm(row["normalized_phrase"]) for row in rows}) != 89:
        raise ValueError("Plan contains duplicate normalized phrases")
    if any(row.get("semantic_class") != "Коммерс" for row in rows):
        raise ValueError("Every approved row must have semantic_class=Коммерс")
    depths = Counter(int(row["selected_task_depth"]) for row in rows)
    if depths != Counter({1: 75, 2: 14}):
        raise ValueError(f"Unexpected approved depth distribution: {dict(depths)}")
    both = sum(set(split_values(row.get("observed_depths", "").replace("|", " || "))) == {"1", "2"} for row in rows)
    if both != 11:
        raise ValueError(f"Expected 11 cross-depth overlaps; got {both}")
    if any(row.get("match_result") != "NOT_FOUND" for row in rows):
        raise ValueError("Approved plan is stale or contains a non-NOT_FOUND reconciliation row")
    return rows


def inspect_and_apply(db_path: Path, plan: list[dict[str, str]], region: str, apply: bool,
                      partition_dir: Path | None = None) -> dict:
    region = canonical_region_id(region)
    uri = f"file:{db_path.resolve().as_posix()}?mode={'rw' if apply else 'ro'}"
    connection = sqlite3.connect(uri, uri=True, timeout=30)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute("PRAGMA busy_timeout=30000")
    if not apply:
        connection.execute("PRAGMA query_only=ON")
    now = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    results = []
    total_lineage = 0
    journal_tasks: list[dict] = []
    reader_context = (
        use_verified_partitioned_observations(connection, partition_dir)
        if partition_dir is not None else nullcontext(connection)
    )
    reader_context.__enter__()
    try:
        if apply:
            connection.execute("BEGIN IMMEDIATE")
        for item in plan:
            phrase = item["phrase"].strip()
            normalized = norm(item["normalized_phrase"])
            depth = int(item["selected_task_depth"])
            expected_id = task_id_for(normalized, region)
            keyword = connection.execute(
                "SELECT keyword_id, display_query FROM keywords WHERE normalized_query=?",
                (normalized,),
            ).fetchone()
            if keyword is None:
                raise ValueError(f"Candidate keyword missing from SQLite: {phrase}")
            if keyword["keyword_id"] != keyword_id_for(normalized):
                # The DB's existing stable keyword ID is authoritative; task ID is still phrase-derived.
                pass

            observation_ids = split_values(item.get("observation_ids", ""))
            if not observation_ids:
                raise ValueError(f"No source observation IDs for: {phrase}")
            placeholders = ",".join("?" for _ in observation_ids)
            raw_observations = connection.execute(
                f"""SELECT o.observation_id, o.keyword_id, o.run_id, o.base_phrase,
                           o.region_id, o.impressions, o.collected_at
                    FROM keyword_observations o
                    JOIN keywords candidate ON candidate.keyword_id=o.keyword_id
                    WHERE o.observation_id IN ({placeholders})
                      AND candidate.normalized_query=? AND o.region_id=?""",
                (*observation_ids, normalized, str(region)),
            ).fetchall()
            observations = []
            for raw in raw_observations:
                parent = connection.execute(
                    "SELECT keyword_id FROM keywords WHERE normalized_query=?",
                    (norm(raw["base_phrase"]),),
                ).fetchone()
                if parent is None:
                    raise ValueError(f"Parent keyword missing for {phrase}: {raw['base_phrase']}")
                parent_task = connection.execute(
                    """SELECT task_id, depth, status, root_keyword_id
                       FROM semantic_expansion_tasks
                       WHERE keyword_id=? AND region_id=?""",
                    (parent["keyword_id"], str(region)),
                ).fetchone()
                observations.append({
                    **dict(raw),
                    "parent_keyword_id": parent["keyword_id"],
                    "parent_task_id": parent_task["task_id"] if parent_task else None,
                    "parent_depth": parent_task["depth"] if parent_task else None,
                    "parent_status": parent_task["status"] if parent_task else None,
                    "parent_root_id": parent_task["root_keyword_id"] if parent_task else None,
                })
            by_id = {row["observation_id"]: row for row in observations}
            if set(by_id) != set(observation_ids):
                missing = sorted(set(observation_ids) - set(by_id))
                raise ValueError(f"Source observations missing/mismatched for {phrase}: {missing}")
            if len(observations) != int(item["observation_rows"]):
                raise ValueError(f"Observation count changed for {phrase}")

            support = []
            for obs in observations:
                actual_depth = int(obs["parent_depth"]) + 1 if obs["parent_depth"] is not None else 1
                if obs["parent_task_id"] and obs["parent_status"] != "collected":
                    raise ValueError(f"Parent task is not collected for {phrase}: {obs['parent_task_id']} ({obs['parent_status']})")
                if actual_depth == depth:
                    support.append(obs)
            if not support:
                raise ValueError(f"No source observations support approved depth {depth}: {phrase}")

            existing = connection.execute(
                "SELECT task_id, depth, status FROM semantic_expansion_tasks WHERE keyword_id=? AND region_id=?",
                (keyword["keyword_id"], str(region)),
            ).fetchone()
            if existing:
                raise ValueError(
                    f"Candidate already exists in queue; refusing duplicate or silent skip: "
                    f"{phrase} task={existing['task_id']} depth={existing['depth']} status={existing['status']}"
                )

            primary = sorted(support, key=lambda row: (-int(row["impressions"]), row["collected_at"], row["observation_id"]))[0]
            primary_root = primary["parent_root_id"] or primary["parent_keyword_id"]
            source_run = primary["run_id"]
            if not connection.execute("SELECT 1 FROM pipeline_runs WHERE run_id=?", (source_run,)).fetchone():
                raise ValueError(f"Source pipeline run missing for {phrase}: {source_run}")

            lineage_specs = []
            journal_lineage = []
            for obs in support:
                root_id = obs["parent_root_id"] or obs["parent_keyword_id"]
                lineage_specs.append((obs, root_id))
                journal_lineage.append({
                    "parent_keyword_id": obs["parent_keyword_id"],
                    "source_observation_id": obs["observation_id"],
                    "root_keyword_id": root_id,
                    "depth": depth,
                    "source_run_id": obs["run_id"],
                    "created_at": now,
                })
            journal_tasks.append({
                "task_id": expected_id,
                "keyword_id": keyword["keyword_id"],
                "region_id": str(region),
                "depth": depth,
                "root_keyword_id": primary_root,
                "status": "pending",
                "priority": min(int(primary["impressions"]), 2_000_000_000),
                "max_impressions": max(int(obs["impressions"]) for obs in support),
                "source_collection_run_id": source_run,
                "created_at": now,
                "updated_at": now,
                "create_task": True,
                "lineage": journal_lineage,
            })
            results.append({
                "phrase": phrase, "normalized_phrase": normalized, "task_id": expected_id,
                "depth": depth, "status": "pending", "source_observation_count": len(observation_ids),
                "lineage_rows_to_create": len(lineage_specs), "source_run_id": source_run,
                "max_impressions": max(int(obs["impressions"]) for obs in support),
                "supporting_observation_ids": " || ".join(obs["observation_id"] for obs, _ in lineage_specs),
            })
            if apply:
                connection.execute(
                    """INSERT INTO semantic_expansion_tasks(
                         task_id, keyword_id, region_id, depth, root_keyword_id, status,
                         priority, max_impressions, source_collection_run_id, created_at, updated_at
                       ) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?)""",
                    (expected_id, keyword["keyword_id"], str(region), depth, primary_root,
                     min(int(primary["impressions"]), 2_000_000_000),
                     max(int(obs["impressions"]) for obs in support), source_run, now, now),
                )
                for obs, root_id in lineage_specs:
                    connection.execute(
                        """INSERT INTO semantic_expansion_lineage(
                             task_id, parent_keyword_id, source_observation_id,
                             root_keyword_id, depth, source_run_id, created_at
                           ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
                        (expected_id, obs["parent_keyword_id"], obs["observation_id"],
                         root_id, depth, obs["run_id"], now),
                    )
                total_lineage += len(lineage_specs)

        if apply:
            task_ids = [row["task_id"] for row in results]
            queued = connection.execute(
                "SELECT COUNT(*) FROM semantic_expansion_tasks WHERE task_id IN (" +
                ",".join("?" for _ in task_ids) + ") AND region_id=? AND status='pending'",
                (*task_ids, str(region)),
            ).fetchone()[0]
            depth_counts = {
                int(row["depth"]): int(row["n"])
                for row in connection.execute(
                    "SELECT depth, COUNT(*) AS n FROM semantic_expansion_tasks "
                    "WHERE task_id IN (" + ",".join("?" for _ in task_ids) + ") "
                    "AND region_id=? GROUP BY depth",
                    (*task_ids, str(region)),
                ).fetchall()
            }
            lineage_count = connection.execute(
                "SELECT COUNT(*) FROM semantic_expansion_lineage WHERE task_id IN (" +
                ",".join("?" for _ in task_ids) + ")",
                task_ids,
            ).fetchone()[0]
            if queued != 89 or depth_counts != {1: 75, 2: 14} or lineage_count != total_lineage:
                raise RuntimeError(
                    "Post-insert verification failed: "
                    f"pending={queued}, depths={depth_counts}, lineage={lineage_count}/{total_lineage}"
                )
            # The journal event is the durable source of truth. Discard these
            # validation-only writes before publishing; replay will apply the
            # complete 89-task + lineage payload in one SQLite transaction.
            connection.rollback()
    except BaseException:
        if apply:
            connection.rollback()
        import sys
        reader_context.__exit__(*sys.exc_info())
        raise
    else:
        reader_context.__exit__(None, None, None)
    finally:
        connection.close()

    if apply:
        import hashlib
        from scripts.storage.queue_journal_release_store import read_queue_events
        from scripts.storage.queue_journal_service import append_and_replay_queue_event
        identity = {
            "region_id": str(region),
            "tasks": [
                {
                    "task_id": item["task_id"],
                    "keyword_id": item["keyword_id"],
                    "depth": item["depth"],
                    "root_keyword_id": item["root_keyword_id"],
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
                for item in journal_tasks
            ],
        }
        event_id = "approved-tasks-enqueued:" + hashlib.sha256(
            json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        stream_id = f"semantic-expansion-region-{region}"
        precondition = {"region_id": str(region), "approved_task_count": 89}
        payload = {
            "region_id": str(region),
            "task_ids": [item["task_id"] for item in journal_tasks],
            "keywords": [],
            "tasks": journal_tasks,
        }
        prior = [event for event in read_queue_events("Metallianoru/scripts", stream_id)
                 if event["event_id"] == event_id]
        if len(prior) > 1:
            raise RuntimeError(f"duplicate approved enqueue event: {event_id}")
        if prior:
            if prior[0]["event_type"] != "approved_tasks_enqueued" or prior[0]["precondition"] != precondition:
                raise RuntimeError("existing approved enqueue event conflicts with current plan")
            payload = prior[0]["payload"]
        from scripts.storage.task_run_catalog import _apply_queue_event
        append_and_replay_queue_event(
            db_path=db_path, repo="Metallianoru/scripts", stream_id=stream_id,
            event_id=event_id, event_type="approved_tasks_enqueued",
            payload=payload, precondition=precondition, apply_event=_apply_queue_event,
        )

    counts = dict(Counter(str(row["depth"]) for row in results))
    return {
        "mode": "applied" if apply else "read_only_preview",
        "region": str(region), "approved_candidates": len(results),
        "tasks_by_depth": counts, "tasks_created": len(results) if apply else 0,
        "lineage_rows_created": total_lineage if apply else 0,
        "sqlite_writes": 1 if apply else 0, "wordstat_api_calls": 0,
        "tasks": results,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--partitions", type=Path, help="Complete restored and catalog-verified partition directory.")
    parser.add_argument("--plan", required=True)
    parser.add_argument("--region", default="225")
    parser.add_argument("--output", required=True)
    parser.add_argument("--apply", action="store_true", help="Write exact approved tasks to SQLite")
    args = parser.parse_args()
    plan = load_plan(Path(args.plan))
    result = inspect_and_apply(Path(args.db), plan, str(args.region), args.apply, args.partitions)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=[
            "phrase", "normalized_phrase", "task_id", "depth", "status",
            "source_observation_count", "lineage_rows_to_create", "source_run_id",
            "max_impressions", "supporting_observation_ids",
        ])
        writer.writeheader()
        writer.writerows(result.pop("tasks"))
    result["output"] = str(output)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
