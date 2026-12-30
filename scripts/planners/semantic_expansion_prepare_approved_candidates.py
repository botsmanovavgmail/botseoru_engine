#!/usr/bin/env python3
"""Read-only preparation report for owner-approved semantic expansion candidates."""
from __future__ import annotations

import argparse
import csv
import json
import sqlite3
from collections import Counter
from pathlib import Path

from scripts.storage.partitioned_wordstat_compat import use_verified_partitioned_observations


def norm(value: str) -> str:
    return " ".join((value or "").casefold().split())


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", required=True)
    p.add_argument("--partitions", type=Path, help="Complete restored and catalog-verified partition directory.")
    p.add_argument("--candidates", required=True)
    p.add_argument("--region", default="225")
    p.add_argument("--output", required=True)
    args = p.parse_args()

    with Path(args.candidates).open("r", encoding="utf-8-sig", newline="") as f:
        candidates = list(csv.DictReader(f))
    if not candidates:
        raise RuntimeError("Candidate CSV is empty")

    db = Path(args.db)
    conn = sqlite3.connect(f"file:{db.resolve().as_posix()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    try:
        query = """
            SELECT k.normalized_query, k.display_query, o.region_id, o.run_id,
                   o.base_phrase, o.impressions, o.observation_id, o.collected_at
            FROM keyword_observations o
            JOIN keywords k ON k.keyword_id=o.keyword_id
            WHERE o.region_id=?
            ORDER BY k.normalized_query, o.impressions DESC, o.collected_at DESC
        """
        if args.partitions is None:
            obs = conn.execute(query, (str(args.region),)).fetchall()
        else:
            with use_verified_partitioned_observations(conn, args.partitions):
                obs = conn.execute(query, (str(args.region),)).fetchall()
        parent_tasks = conn.execute("""
            SELECT k.normalized_query, t.task_id, t.depth, t.status, t.region_id
            FROM semantic_expansion_tasks t
            JOIN keywords k ON k.keyword_id=t.keyword_id
            WHERE t.region_id=?
        """, (str(args.region),)).fetchall()
    finally:
        conn.close()

    index: dict[str, list[sqlite3.Row]] = {}
    for row in obs:
        index.setdefault(norm(row["normalized_query"]), []).append(row)
    task_index = {norm(row["normalized_query"]): row for row in parent_tasks}

    fields = [
        "normalized_phrase", "phrase", "proposed_class", "candidate_source_runs",
        "source_observation_found", "observation_run_id", "region_id", "impressions",
        "parent_phrase", "parent_task_id", "parent_task_status", "parent_task_depth",
        "proposed_task_depth", "observation_id", "collected_at",
    ]
    out = []
    found = set()
    for c in candidates:
        key = norm(c.get("normalized_phrase") or c.get("phrase"))
        matches = index.get(key, [])
        if not matches:
            out.append({
                "normalized_phrase": key, "phrase": c.get("phrase", ""),
                "proposed_class": c.get("proposed_class", ""),
                "candidate_source_runs": c.get("source_runs", ""),
                "source_observation_found": "no",
            })
            continue
        found.add(key)
        for row in matches:
            parent_task = task_index.get(norm(row["base_phrase"]))
            parent_depth = parent_task["depth"] if parent_task else None
            proposed_depth = int(parent_depth) + 1 if parent_depth is not None else 1
            out.append({
                "normalized_phrase": key, "phrase": c.get("phrase", ""),
                "proposed_class": c.get("proposed_class", ""),
                "candidate_source_runs": c.get("source_runs", ""),
                "source_observation_found": "yes",
                "observation_run_id": row["run_id"], "region_id": row["region_id"],
                "impressions": row["impressions"], "parent_phrase": row["base_phrase"],
                "parent_task_id": parent_task["task_id"] if parent_task else "",
                "parent_task_status": parent_task["status"] if parent_task else "",
                "parent_task_depth": parent_depth, "proposed_task_depth": proposed_depth,
                "observation_id": row["observation_id"], "collected_at": row["collected_at"],
            })

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(out)

    summary = {
        "approved_candidates": len(candidates),
        "unique_candidates": len({norm(c.get("normalized_phrase") or c.get("phrase")) for c in candidates}),
        "candidates_with_source_observations": len(found),
        "candidates_without_source_observations": len(candidates) - len(found),
        "source_observation_rows": sum(1 for r in out if r.get("source_observation_found") == "yes"),
        "region": str(args.region),
        "proposed_task_depth_counts": dict(Counter(str(r["proposed_task_depth"]) for r in out if r.get("proposed_task_depth"))),
        "mode": "read_only_preview",
        "sqlite_writes": 0,
        "wordstat_api_calls": 0,
        "output": str(output),
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
