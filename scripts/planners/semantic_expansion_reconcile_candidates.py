#!/usr/bin/env python3
"""Read-only reconciliation of approved semantic candidates against SQLite tasks."""
from __future__ import annotations

import argparse
import csv
import json
import sqlite3
from collections import Counter
from pathlib import Path


def normalize(value: str) -> str:
    return " ".join((value or "").casefold().split())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--candidates", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--region", default="225")
    parser.add_argument("--tasks-output", help="Optional CSV inventory of every SQLite queue task")
    args = parser.parse_args()

    candidate_path = Path(args.candidates)
    db_path = Path(args.db)
    output_path = Path(args.output)
    if not candidate_path.is_file():
        raise FileNotFoundError(candidate_path)
    if not db_path.is_file():
        raise FileNotFoundError(db_path)

    with candidate_path.open("r", encoding="utf-8-sig", newline="") as handle:
        candidates = list(csv.DictReader(handle))
    if not candidates:
        raise RuntimeError("Candidate CSV is empty")
    required = {"normalized_phrase", "phrase", "proposed_class", "collection_status"}
    missing_columns = required - set(candidates[0])
    if missing_columns:
        raise RuntimeError(f"Candidate CSV missing columns: {sorted(missing_columns)}")

    # Open SQLite strictly read-only; do not initialize schema or create WAL files.
    uri = f"file:{db_path.resolve().as_posix()}?mode=ro"
    connection = sqlite3.connect(uri, uri=True)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only = ON")
    try:
        table_names = {
            row["name"] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        required_tables = {"keywords", "semantic_expansion_tasks", "semantic_expansion_lineage"}
        missing_tables = required_tables - table_names
        if missing_tables:
            raise RuntimeError(f"SQLite missing required tables: {sorted(missing_tables)}")

        rows = connection.execute(
            """
            SELECT
                t.task_id, k.normalized_query, k.display_query, t.region_id,
                t.status, t.depth, t.priority, t.max_impressions,
                t.source_collection_run_id, t.attempts, t.created_at,
                t.updated_at, t.last_error, COUNT(l.task_id) AS lineage_count
            FROM semantic_expansion_tasks AS t
            JOIN keywords AS k ON k.keyword_id = t.keyword_id
            LEFT JOIN semantic_expansion_lineage AS l ON l.task_id = t.task_id
            GROUP BY t.task_id
            ORDER BY k.normalized_query, t.region_id
            """
        ).fetchall()
    finally:
        connection.close()

    task_index: dict[str, list[sqlite3.Row]] = {}
    for task in rows:
        task_index.setdefault(normalize(task["normalized_query"]), []).append(task)

    output_fields = [
        "normalized_phrase", "phrase", "proposed_class", "candidate_collection_status",
        "candidate_source_runs", "match_result", "task_id", "task_region",
        "target_region_match", "task_status", "depth", "priority", "max_impressions",
        "task_source_collection_run_id", "attempts", "lineage_count",
        "task_created_at", "task_updated_at", "last_error",
    ]
    report_rows: list[dict[str, str]] = []
    candidate_counts = Counter()
    task_status_counts = Counter()
    target_region_counts = Counter()
    matched_candidate_keys: set[str] = set()

    for candidate in candidates:
        key = normalize(candidate["normalized_phrase"] or candidate["phrase"])
        matches = task_index.get(key, [])
        candidate_counts["total"] += 1
        if not matches:
            candidate_counts["not_found"] += 1
            target_region_counts["not_found"] += 1
            report_rows.append({
                "normalized_phrase": key,
                "phrase": candidate["phrase"],
                "proposed_class": candidate["proposed_class"],
                "candidate_collection_status": candidate["collection_status"],
                "candidate_source_runs": candidate.get("source_runs", ""),
                "match_result": "NOT_FOUND",
                "target_region_match": "no",
            })
            continue

        matched_candidate_keys.add(key)
        candidate_counts["matched"] += 1
        if len(matches) > 1:
            candidate_counts["multiple_region_matches"] += 1
        for task in matches:
            region_match = str(task["region_id"]) == str(args.region)
            status = str(task["status"])
            task_status_counts[status] += 1
            target_region_counts["matched" if region_match else "other_region_only"] += 1
            report_rows.append({
                "normalized_phrase": key,
                "phrase": candidate["phrase"],
                "proposed_class": candidate["proposed_class"],
                "candidate_collection_status": candidate["collection_status"],
                "candidate_source_runs": candidate.get("source_runs", ""),
                "match_result": "MATCHED" if region_match else "MATCHED_OTHER_REGION",
                "task_id": str(task["task_id"]),
                "task_region": str(task["region_id"]),
                "target_region_match": "yes" if region_match else "no",
                "task_status": status,
                "depth": str(task["depth"]),
                "priority": str(task["priority"]),
                "max_impressions": str(task["max_impressions"]),
                "task_source_collection_run_id": str(task["source_collection_run_id"] or ""),
                "attempts": str(task["attempts"]),
                "lineage_count": str(task["lineage_count"]),
                "task_created_at": str(task["created_at"]),
                "task_updated_at": str(task["updated_at"]),
                "last_error": str(task["last_error"] or ""),
            })

    output_path.parent.mkdir(parents=True, exist_ok=True)
    tasks_output_path = Path(args.tasks_output) if args.tasks_output else None
    if tasks_output_path:
        tasks_output_path.parent.mkdir(parents=True, exist_ok=True)
        task_fields = [
            "task_id", "normalized_query", "display_query", "region_id", "status",
            "depth", "priority", "max_impressions", "source_collection_run_id",
            "attempts", "lineage_count", "created_at", "updated_at", "last_error",
        ]
        with tasks_output_path.open("w", encoding="utf-8-sig", newline="") as task_handle:
            task_writer = csv.DictWriter(task_handle, fieldnames=task_fields)
            task_writer.writeheader()
            for task in rows:
                task_writer.writerow({
                    "task_id": task["task_id"],
                    "normalized_query": task["normalized_query"],
                    "display_query": task["display_query"],
                    "region_id": task["region_id"],
                    "status": task["status"],
                    "depth": task["depth"],
                    "priority": task["priority"],
                    "max_impressions": task["max_impressions"],
                    "source_collection_run_id": task["source_collection_run_id"],
                    "attempts": task["attempts"],
                    "lineage_count": task["lineage_count"],
                    "created_at": task["created_at"],
                    "updated_at": task["updated_at"],
                    "last_error": task["last_error"],
                })
    with output_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=output_fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(report_rows)

    summary = {
        "candidate_rows": len(candidates),
        "unique_candidate_phrases": len({normalize(c["normalized_phrase"] or c["phrase"]) for c in candidates}),
        "candidate_phrases_found_in_any_region": candidate_counts["matched"],
        "candidate_phrases_not_found": candidate_counts["not_found"],
        "candidates_with_multiple_region_task_records": candidate_counts["multiple_region_matches"],
        "target_region": str(args.region),
        "task_records_by_target_region_match": dict(target_region_counts),
        "matched_task_records_by_status": dict(task_status_counts),
        "all_sqlite_task_records_by_status": dict(Counter(str(task["status"]) for task in rows)),
        "all_sqlite_task_records_by_region": dict(Counter(str(task["region_id"]) for task in rows)),
        "sqlite_semantic_expansion_task_records_total": len(rows),
        "database_mode": "read_only",
        "wordstat_api_calls": 0,
        "sqlite_writes": 0,
        "report_path": str(output_path),
        "tasks_inventory_path": str(tasks_output_path) if tasks_output_path else None,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print("SUMMARY_JSON=" + json.dumps(summary, ensure_ascii=False, separators=(",", ":")))


if __name__ == "__main__":
    main()
