"""Validate a classifier implementation against the immutable full-corpus baseline."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from pathlib import Path
from typing import Callable

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))

from scripts.planners.semantic_relevance import classify_query, classify_query_legacy  # noqa: E402

BASELINE_DIR = ROOT_DIR / "reports" / "semantic_expansion" / "baselines"
DEFAULT_BASELINE = BASELINE_DIR / "semantic_classifier_baseline_2026-12-16.csv"
DEFAULT_MANIFEST = BASELINE_DIR / "semantic_classifier_baseline_2026-12-16.json"
FIELDS = ("relevance", "intent", "content_intent", "segment", "reason")


def validate_classifier_pair(path: Path, manifest_path: Path, left: Callable[[str], dict[str, str]], right: Callable[[str], dict[str, str]]) -> dict[str, object]:
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != manifest.get("csv_sha256"):
        raise RuntimeError("Baseline checksum mismatch during classifier-pair validation.")
    compared = 0
    mismatches: list[dict[str, object]] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=manifest.get("delimiter", ";"))
        for row in reader:
            query = row["query"]
            left_result, right_result = left(query), right(query)
            compared += 1
            differences = {field: {"left": left_result.get(field, ""), "right": right_result.get(field, "")} for field in FIELDS if left_result.get(field, "") != right_result.get(field, "")}
            if differences:
                mismatches.append({"query": query, "differences": differences})
    return {"expected_queries": manifest.get("unique_queries"), "compared_queries": compared, "mismatch_count": len(mismatches), "parity": not mismatches and compared == manifest.get("unique_queries"), "mismatches": mismatches[:100]}

def validate_baseline(
    path: Path,
    manifest_path: Path,
    classifier: Callable[[str], dict[str, str]] = classify_query,
) -> dict[str, object]:
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != manifest.get("csv_sha256"):
        raise RuntimeError(
            f"Baseline checksum mismatch: expected {manifest.get('csv_sha256')}, got {digest}"
        )

    compared = 0
    mismatches: list[dict[str, object]] = []
    seen: set[str] = set()
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=manifest.get("delimiter", ";"))
        required = {"query", "normalized_query", *FIELDS}
        if not required.issubset(reader.fieldnames or []):
            raise RuntimeError(f"Baseline is missing fields: {sorted(required - set(reader.fieldnames or []))}")
        for row in reader:
            query = row["query"]
            normalized = row["normalized_query"]
            if normalized in seen:
                raise RuntimeError(f"Duplicate normalized query in baseline: {normalized}")
            seen.add(normalized)
            actual = classifier(query)
            compared += 1
            for field in FIELDS:
                expected_value = row.get(field, "") or ""
                actual_value = actual.get(field, "") or ""
                if expected_value != actual_value:
                    mismatches.append({
                        "query": query,
                        "normalized_query": normalized,
                        "field": field,
                        "expected": expected_value,
                        "actual": actual_value,
                    })
                    if len(mismatches) >= 1000:
                        break
            if len(mismatches) >= 1000:
                break

    expected_count = int(manifest["unique_queries"])
    if compared != expected_count and not mismatches:
        raise RuntimeError(f"Baseline row count mismatch: expected {expected_count}, got {compared}")
    return {
        "baseline": str(path.relative_to(ROOT_DIR)),
        "baseline_sha256": digest,
        "baseline_classifier_commit": manifest.get("classifier_source_commit"),
        "expected_queries": expected_count,
        "compared_queries": compared,
        "mismatch_count": len(mismatches),
        "mismatches_truncated": len(mismatches) >= 1000,
        "mismatches": mismatches,
        "parity": compared == expected_count and not mismatches,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, default=DEFAULT_BASELINE)
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--output", type=Path, help="Optional JSON report path")
    args = parser.parse_args()

    report = validate_baseline(args.baseline, args.manifest)
    rendered = json.dumps(report, ensure_ascii=False, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\\n", encoding="utf-8")
    print(rendered)
    return 0 if report["parity"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
