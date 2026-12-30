"""Audit semantic-expansion Wordstat observations without external API calls."""
from __future__ import annotations

import argparse
import hashlib
import csv
import json
import re
import sqlite3
import sys
from contextlib import closing
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))

from common.config import DEFAULT_DB_PATH  # noqa: E402
from scripts.planners.semantic_relevance import classify_query, classify_query_legacy  # noqa: E402
from scripts.storage.partitioned_wordstat_compat import use_verified_partitioned_observations  # noqa: E402


def cluster_for(query: str, classification: dict[str, str]) -> str:
    text = query.casefold()
    if classification["segment"] == "brand":
        return "brand_navigation"
    if classification["segment"] == "equipment":
        return "specialized_equipment"
    if classification["relevance"] != "relevant":
        return "manual_review" if classification["relevance"] == "uncertain" else "irrelevant"
    if any(x in text for x in ("кухн", "гарнитур", "столешниц")):
        return "kitchens"
    if (
        re.search(r"\bрабоч\w*\s+стол\w*\b|\bстол\w*\s+рабоч\w*\b|\bрабоч\w*\s+поверхност\w*\s+стол\w*\b", text)
        or any(x in text for x in (
            "компьютерн", "офисн", "письменн", "геймер",
            "стол стоя", "стоячий стол", "регулируем", "регулировк",
            "для мастерской", "для кабинета", "для компьютера",
        ))
    ):
        return "work_and_computer_desks"
    if any(x in text for x in ("диван", "кресл", "мягк", "матрас")):
        return "upholstered_furniture"
    if any(x in text for x in ("шкаф", "гардероб", "комод", "тумб", "полк")):
        return "storage_furniture"
    if "стол" in text:
        return "tables"
    if any(x in text for x in ("мебел", "стул", "кроват", "фасад")):
        return "other_furniture"
    return "other_relevant"


def audit_database(
    db_path: Path,
    output_dir: Path,
    run_ids: list[str] | None = None,
    classifier=classify_query,
    partition_dir: Path | None = None,
) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    # Open an existing registry strictly read-only: no schema initialization,
    # WAL mode changes, migrations, or accidental database writes.
    database_uri = Path(db_path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(database_uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        sql = """
            SELECT pr.run_id, pr.started_at, pr.finished_at, pr.status, pr.config_json,
                   o.observation_id, o.base_phrase, o.impressions, o.region_id,
                   k.normalized_query, k.display_query
            FROM pipeline_runs pr
            JOIN keyword_observations o ON o.run_id = pr.run_id
            JOIN keywords k ON k.keyword_id = o.keyword_id
            WHERE pr.stage = 'wordstat_collection'
              AND (pr.config_json LIKE '%semantic_expansion_queue%'
                   OR pr.run_id LIKE 'WORDSTAT-EXP-%')
        """
        params: list[object] = []
        if run_ids:
            sql += " AND pr.run_id IN (" + ",".join("?" for _ in run_ids) + ")"
            params.extend(run_ids)
        sql += " ORDER BY k.normalized_query, o.impressions DESC"
        if partition_dir is None:
            rows = [dict(row) for row in db.execute(sql, params).fetchall()]
        else:
            with use_verified_partitioned_observations(db, partition_dir):
                rows = [dict(row) for row in db.execute(sql, params).fetchall()]
        task_rows = db.execute(
            """
            SELECT t.task_id, k.display_query, t.status, t.attempts, t.last_error,
                   t.max_impressions, t.region_id, t.source_collection_run_id
            FROM semantic_expansion_tasks t
            JOIN keywords k ON k.keyword_id = t.keyword_id
            WHERE t.source_collection_run_id IS NOT NULL
            ORDER BY t.priority DESC, k.display_query
            """
        ).fetchall()

    if not rows:
        raise RuntimeError("No semantic-expansion observations found in SQLite.")

    grouped: dict[str, dict] = {}
    for row in rows:
        key = row["normalized_query"]
        item = grouped.setdefault(key, {
            "query": row["display_query"],
            "normalized_query": key,
            "max_impressions": 0,
            "observation_count": 0,
            "base_phrases": set(),
            "run_ids": set(),
            "region_ids": set(),
        })
        item["max_impressions"] = max(item["max_impressions"], int(row["impressions"]))
        item["observation_count"] += 1
        item["base_phrases"].add(row["base_phrase"])
        item["run_ids"].add(row["run_id"])
        item["region_ids"].add(row["region_id"])

    audited = []
    for item in grouped.values():
        classification = classifier(item["query"])
        audited.append({
            **item,
            "classification": classification,
            "cluster": cluster_for(item["query"], classification),
        })
    audited.sort(key=lambda x: (-x["max_impressions"], x["normalized_query"]))

    # Capture the pre-refactor classifier output exactly once. This immutable
    # corpus snapshot is the parity reference for future classifier rewrites.
    baseline_dir = output_dir / "baselines"
    baseline_dir.mkdir(parents=True, exist_ok=True)
    baseline_path = baseline_dir / "semantic_classifier_baseline_2026-12-16.csv"
    baseline_manifest_path = baseline_dir / "semantic_classifier_baseline_2026-12-16.json"
    baseline_fields = [
        "query", "normalized_query", "relevance", "intent",
        "content_intent", "segment", "reason",
    ]
    if not baseline_path.exists():
        with baseline_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=baseline_fields, delimiter=";")
            writer.writeheader()
            for item in sorted(audited, key=lambda x: x["normalized_query"]):
                classification = item["classification"]
                writer.writerow({
                    "query": item["query"],
                    "normalized_query": item["normalized_query"],
                    "relevance": classification.get("relevance", ""),
                    "intent": classification.get("intent", ""),
                    "content_intent": classification.get("content_intent", ""),
                    "segment": classification.get("segment", ""),
                    "reason": classification.get("reason", ""),
                })
    digest = hashlib.sha256(baseline_path.read_bytes()).hexdigest()
    classifier_name = getattr(classifier, "__name__", "custom")
    if baseline_manifest_path.exists():
        try:
            existing_manifest = json.loads(baseline_manifest_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            existing_manifest = None
        if existing_manifest is not None:
            if existing_manifest.get("csv_sha256") != digest:
                raise RuntimeError("Immutable classifier baseline checksum mismatch.")
            if existing_manifest.get("classifier", "classify_query") != classifier_name:
                existing_manifest = None
        else:
            existing_manifest = None
    else:
        existing_manifest = None
    if existing_manifest is None:
        baseline_manifest = {
            "purpose": (
                "Immutable pre-refactor semantic classifier parity baseline"
                if classifier_name == "classify_query"
                else "Full-corpus audit snapshot produced by the independent shadow classifier"
            ),
            "classifier": classifier_name,
            "captured_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "classifier_source_commit": __import__("os").environ.get("GITHUB_SHA", "local-unpinned"),
            "raw_observations": len(rows),
            "unique_queries": len(audited),
            "csv_file": baseline_path.name,
            "csv_sha256": digest,
            "delimiter": ";",
            "encoding": "utf-8",
            "sort": "normalized_query ascending",
            "classification_fields": baseline_fields[2:],
        }
        baseline_manifest_path.write_text(
            json.dumps(baseline_manifest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )

    desktop_related = [
        item for item in audited
        if re.search(r"\bрабоч\w*\s+стол\w*\b|\bстол\w*\s+рабоч\w*\b|\b(?:remote\s+desktop|rdp|mstsc|anydesk|teamviewer|vnc)\b", item["query"].casefold())
    ]
    desktop_relevance_counts = Counter(x["classification"]["relevance"] for x in desktop_related)
    desktop_reason_counts = Counter(x["classification"]["reason"] for x in desktop_related)
    desktop_software_pattern = re.compile(
        r"\b(?:windows|виндовс|macos|linux|ubuntu|android|андроид|ios|rdp|mstsc|anydesk|teamviewer|vnc|удал[её]нн\w*|виртуальн\w*|облачн\w*|панел\w*\s+задач\w*|ярлык\w*|знач\w*|иконк\w*)\b"
        r"|\b(?:изменить|поменять|удалить|убрать|переключить|восстановить|пропал|ошибка|завис)\b.*\bрабоч\w*\s+стол\w*\b"
    )
    desktop_software_leaks = [
        item for item in desktop_related
        if item["classification"]["relevance"] == "relevant"
        and desktop_software_pattern.search(item["query"].casefold())
    ]

    relevance_counts = Counter(x["classification"]["relevance"] for x in audited)
    intent_counts = Counter(x["classification"]["intent"] for x in audited)
    segment_counts = Counter(x["classification"]["segment"] for x in audited)
    cluster_counts = Counter(x["cluster"] for x in audited)
    run_summaries = {}
    for row in rows:
        run_summaries.setdefault(row["run_id"], {
            "run_id": row["run_id"], "status": row["status"],
            "started_at": row["started_at"], "rows": 0,
        })
        run_summaries[row["run_id"]]["rows"] += 1

    csv_path = output_dir / "semantic_expansion_audit.csv"
    with csv_path.open("w", encoding="utf-8-sig", newline="") as handle:
        fields = [
            "query", "normalized_query", "max_impressions", "observation_count",
            "relevance", "intent", "segment", "reason", "proposed_cluster",
            "base_phrases", "run_ids", "region_ids",
        ]
        writer = csv.DictWriter(handle, fieldnames=fields, delimiter=";")
        writer.writeheader()
        for item in audited:
            c = item["classification"]
            writer.writerow({
                "query": item["query"],
                "normalized_query": item["normalized_query"],
                "max_impressions": item["max_impressions"],
                "observation_count": item["observation_count"],
                "relevance": c["relevance"],
                "intent": c["intent"],
                "segment": c["segment"],
                "reason": c["reason"],
                "proposed_cluster": item["cluster"],
                "base_phrases": " | ".join(sorted(item["base_phrases"])),
                "run_ids": " | ".join(sorted(item["run_ids"])),
                "region_ids": " | ".join(sorted(item["region_ids"])),
            })

    manual_review_items = sorted(
        (item for item in audited if item["classification"]["relevance"] == "uncertain"),
        key=lambda item: (-item["max_impressions"], item["normalized_query"]),
    )
    manual_review_path = output_dir / "semantic_expansion_manual_review.csv"
    with manual_review_path.open("w", encoding="utf-8-sig", newline="") as handle:
        fields = [
            "query", "normalized_query", "max_impressions", "observation_count",
            "intent", "reason", "proposed_cluster", "base_phrases", "run_ids", "region_ids",
        ]
        writer = csv.DictWriter(handle, fieldnames=fields, delimiter=";")
        writer.writeheader()
        for item in manual_review_items:
            c = item["classification"]
            writer.writerow({
                "query": item["query"],
                "normalized_query": item["normalized_query"],
                "max_impressions": item["max_impressions"],
                "observation_count": item["observation_count"],
                "intent": c["intent"],
                "reason": c["reason"],
                "proposed_cluster": item["cluster"],
                "base_phrases": " | ".join(sorted(item["base_phrases"])),
                "run_ids": " | ".join(sorted(item["run_ids"])),
                "region_ids": " | ".join(sorted(item["region_ids"])),
            })

    def top_lines(predicate, limit=30):
        selected = [x for x in audited if predicate(x)]
        return [
            f"| {x['query'].replace('|', '/')} | {x['max_impressions']} | "
            f"{x['classification']['intent']} | {x['classification']['reason']} |"
            for x in selected[:limit]
        ]

    lines = [
        "# Semantic expansion audit",
        "",
        f"Generated: {datetime.now(timezone.utc).isoformat(timespec='seconds')}",
        "",
        "## Coverage",
        "",
        f"- Raw observations: **{len(rows):,}**",
        f"- Unique normalized queries: **{len(audited):,}**",
        f"- Duplicate observations removed for the unique-query view: **{len(rows)-len(audited):,}**",
        f"- Collection runs: **{len(run_summaries)}**",
        f"- Regions: **{', '.join(sorted({str(r['region_id']) for r in rows}))}**",
        "",
        "## Relevance",
        "",
    ]
    for key in ("relevant", "uncertain", "irrelevant"):
        lines.append(f"- {key}: **{relevance_counts[key]:,}**")
    lines += [
        "", "## Work-desk and computer-desktop corpus audit", "",
        f"- Unique related queries: **{len(desktop_related):,}**",
        f"- Relevant: **{desktop_relevance_counts['relevant']:,}**",
        f"- Manual review: **{desktop_relevance_counts['uncertain']:,}**",
        f"- Excluded: **{desktop_relevance_counts['irrelevant']:,}**",
        f"- Relevant queries with explicit software/OS signals (leak candidates): **{len(desktop_software_leaks):,}**",
        "", "### Classification reasons", "",
    ]
    for key, value in sorted(desktop_reason_counts.items()):
        lines.append(f"- {key}: **{value:,}**")
    if desktop_software_leaks:
        lines += ["", "### Relevant software-intent leak candidates", "", "| Query | Max impressions | Rule |", "|---|---:|---|"]
        for item in sorted(desktop_software_leaks, key=lambda x: -x["max_impressions"])[:100]:
            lines.append(f"| {item['query'].replace('|', '/')} | {item['max_impressions']} | {item['classification']['reason']} |")
    lines += ["", "## Intent", ""]
    for key, value in sorted(intent_counts.items()):
        lines.append(f"- {key}: **{value:,}**")
    lines += ["", "## Segments", ""]
    for key, value in sorted(segment_counts.items()):
        lines.append(f"- {key}: **{value:,}**")
    lines += ["", "## Proposed clusters", ""]
    for key, value in sorted(cluster_counts.items()):
        lines.append(f"- {key}: **{value:,}**")
    lines += ["", "## Top relevant queries", "", "| Query | Max impressions | Intent | Rule |", "|---|---:|---|---|"]
    lines += top_lines(lambda x: x["classification"]["relevance"] == "relevant")
    lines += ["", "## Highest-volume manual-review queries", "", "| Query | Max impressions | Intent | Rule |", "|---|---:|---|---|"]
    lines += top_lines(lambda x: x["classification"]["relevance"] == "uncertain")
    lines += ["", "## Manual-review queue by reason", ""]
    lines.append(f"- Full queue export: {manual_review_path.name} (**{len(manual_review_items):,} queries; sorted by impressions**)")
    for key, value in sorted(Counter(x["classification"]["reason"] for x in manual_review_items).items(), key=lambda pair: (-pair[1], pair[0])):
        lines.append(f"- {key}: **{value:,}**")
    lines += ["", "## Highest-volume excluded queries", "", "| Query | Max impressions | Intent | Rule |", "|---|---:|---|---|"]
    lines += top_lines(lambda x: x["classification"]["relevance"] == "irrelevant")
    lines += ["", "## Expansion task status", ""]
    task_counts = Counter(row["status"] for row in task_rows)
    for key, value in sorted(task_counts.items()):
        lines.append(f"- {key}: **{value:,}**")
    failed = [row for row in task_rows if row["status"] == "failed"]
    if failed:
        lines += ["", "### Failed tasks", ""]
        for row in failed:
            lines.append(f"- {row['display_query']}: {row['last_error'] or 'no error details'}")
    lines += ["", "## Collection runs", ""]
    for run in sorted(run_summaries.values(), key=lambda x: x["started_at"] or ""):
        lines.append(f"- {run['run_id']}: {run['rows']:,} observations; status={run['status']}")
    lines += [
        "",
        "## Interpretation notes",
        "",
        "- Frequencies are not summed across duplicate observations; the maximum observed value is retained to avoid inflating demand.",
        "- Rule-based relevance and proposed clusters are a first-pass audit, not editorial approval.",
        "- Queries marked uncertain require manual review before they enter the content plan.",
        "- The CSV contains the complete deduplicated query set and provenance fields.",
        "",
    ]
    report_path = output_dir / "semantic_expansion_audit.md"
    report_path.write_text("\n".join(lines), encoding="utf-8")
    summary = {
        "classifier": getattr(classifier, "__name__", "custom"),
        "raw_observations": len(rows),
        "unique_queries": len(audited),
        "relevance": dict(relevance_counts),
        "desktop_related": {
            "unique_queries": len(desktop_related),
            "relevance": dict(desktop_relevance_counts),
            "reasons": dict(desktop_reason_counts),
            "software_intent_leak_candidates": len(desktop_software_leaks),
            "software_intent_leak_examples": [
                {"query": x["query"], "max_impressions": x["max_impressions"],
                 "reason": x["classification"]["reason"]}
                for x in sorted(desktop_software_leaks, key=lambda x: -x["max_impressions"])[:100]
            ],
        },
        "intents": dict(intent_counts),
        "segments": dict(segment_counts),
        "clusters": dict(cluster_counts),
        "runs": run_summaries,
        "csv": str(csv_path),
        "manual_review_csv": str(manual_review_path),
        "manual_review_count": len(manual_review_items),
        "report": str(report_path),
    }
    (output_dir / "semantic_expansion_audit.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit collected semantic-expansion Wordstat data.")
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH))
    parser.add_argument("--partitions", type=Path, help="Complete restored and catalog-verified partition directory.")
    parser.add_argument("--output-dir")
    parser.add_argument("--classifier", choices=("current", "legacy", "shadow"), default="current")
    parser.add_argument("--run-id", action="append", dest="run_ids")
    args = parser.parse_args()
    if args.classifier == "shadow":
        from scripts.planners.semantic_relevance_shadow import classify_query_shadow

        classifier = classify_query_shadow
        default_output = ROOT_DIR / "reports" / "semantic_expansion" / "shadow_audit"
    elif args.classifier == "legacy":
        classifier = classify_query_legacy
        default_output = ROOT_DIR / "reports" / "semantic_expansion" / "legacy_audit"
    else:
        classifier = classify_query
        default_output = ROOT_DIR / "reports" / "semantic_expansion"
    output_dir = Path(args.output_dir) if args.output_dir else default_output
    audit_database(Path(args.db), output_dir, args.run_ids, classifier, args.partitions)


if __name__ == "__main__":
    main()
