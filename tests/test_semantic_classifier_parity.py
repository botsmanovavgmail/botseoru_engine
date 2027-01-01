"""Full-corpus regression guard for the semantic classifier refactor."""
from __future__ import annotations

import ast
import csv
import inspect
import unittest
from pathlib import Path

from scripts.planners import semantic_relevance_shadow
from scripts.planners.semantic_relevance import classify_query, classify_query_legacy

from scripts.planners.semantic_relevance_shadow import classify_query_shadow

from scripts.analyzers.validate_semantic_classifier_parity import (
    DEFAULT_BASELINE,
    DEFAULT_MANIFEST,
    validate_baseline,
    validate_classifier_pair,
)

if not Path(DEFAULT_BASELINE).is_file() or not Path(DEFAULT_MANIFEST).is_file():
    raise unittest.SkipTest("full-corpus classifier fixtures are not included in this public engine snapshot")


class SemanticClassifierFullCorpusParityTests(unittest.TestCase):
    def test_shadow_pipeline_has_no_legacy_classifier_wrapper_dependency(self):
        tree = ast.parse(inspect.getsource(semantic_relevance_shadow))
        legacy_imports = []
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "scripts.planners.semantic_relevance":
                legacy_imports.extend(alias.name for alias in node.names)
        allowed_shared_imports = {
            "BRAND_PATTERNS",
            "COMMERCIAL_RESEARCH",
            "FURNITURE_TERMS",
            "IRRELEVANT_PATTERNS",
            "NAVIGATIONAL_PATTERNS",
            "PRODUCT_CONTEXT",
            "TRANSACTIONAL",
            "_result",
        }
        self.assertEqual(
            set(legacy_imports),
            allowed_shared_imports,
            msg=f"Shadow pipeline may share policy data/result construction only: {legacy_imports}",
        )
        self.assertIn("_classify_query_base_shadow", {
            node.name for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        })

    def test_shadow_pipeline_applies_owner_packages_in_order(self):
        tree = ast.parse(inspect.getsource(semantic_relevance_shadow))
        entry = next(
            node for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "classify_query_shadow"
        )
        calls = [
            node.func.id for node in ast.walk(entry)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
            and node.func.id.startswith("_apply_owner_package_")
        ]
        self.assertEqual(
            calls,
            [
                "_apply_owner_package_3",
                "_apply_owner_package_4",
                "_apply_owner_package_5",
                "_apply_owner_package_6",
                "_apply_owner_package_7",
                "_apply_owner_package_8",
                "_apply_owner_package_9",
                "_apply_owner_package_10",
                "_apply_owner_package_11",
                "_apply_owner_package_33",
                "_apply_owner_package_34",
                "_apply_owner_package_35",
                "_apply_owner_package_36",
                "_apply_owner_package_37",
                "_apply_owner_package_38",
                "_apply_owner_package_39",
                "_apply_owner_package_40",
                "_apply_owner_package_41",
                "_apply_owner_package_42",
                "_apply_owner_package_43",
                "_apply_owner_package_44",
                "_apply_owner_package_45",
            ],
        )

    def _assert_baseline_parity(self, classifier):
        report = validate_baseline(DEFAULT_BASELINE, DEFAULT_MANIFEST, classifier)
        self.assertEqual(report["expected_queries"], 50426)
        self.assertEqual(report["compared_queries"], 50426)
        self.assertEqual(report["mismatch_count"], 0)
        self.assertTrue(report["parity"])

    def _assert_only_approved_owner_package_deltas(self, classifier):
        import json
        manifest = json.loads(DEFAULT_MANIFEST.read_text(encoding="utf-8"))
        changed_queries = set()
        compared = 0
        with DEFAULT_BASELINE.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle, delimiter=manifest.get("delimiter", ";"))
            for row in reader:
                actual = classifier(row["query"])
                compared += 1
                fields = ("relevance", "intent", "content_intent", "segment", "reason")
                expected = {field: row.get(field, "") or "" for field in fields}
                observed = {field: actual.get(field, "") or "" for field in fields}
                if expected != observed:
                    self.assertTrue(
                        (actual.get("reason") or "").startswith(("owner_package_9_", "owner_package_10_", "owner_package_11_", "owner_package_12_", "owner_package_13_", "owner_package_14_", "owner_package_15_", "owner_package_16_", "owner_package_29_", "owner_package_32_", "owner_package_33_", "owner_package_34_", "owner_package_35_", "owner_package_36_", "owner_package_37_", "owner_package_38_", "owner_package_39_", "owner_package_40_", "owner_package_41_", "owner_package_42_", "owner_package_43_", "owner_package_44_", "owner_package_45_", "owner_standalone_tabletop_without_metal_supports", "owner_manual_review_ozon_desktop_exclusion", "owner_manual_review_furniture_collection_or_nonbrand_exclusion")),
                        msg=f"Unapproved baseline delta for {row['query']!r}: {expected} -> {observed}",
                    )
                    changed_queries.add(row["normalized_query"])
        self.assertEqual(compared, 50426)
        self.assertGreater(len(changed_queries), 0)

    def test_legacy_oracle_matches_immutable_50426_query_baseline(self):
        self._assert_baseline_parity(classify_query_legacy)

    def test_shadow_classifier_changes_only_by_approved_owner_package_deltas(self):
        self._assert_only_approved_owner_package_deltas(classify_query_shadow)

    def test_public_classifier_changes_only_by_approved_owner_package_deltas(self):
        self._assert_only_approved_owner_package_deltas(classify_query)

    def test_public_classifier_matches_shadow_on_all_50426_queries(self):
        report = validate_classifier_pair(
            DEFAULT_BASELINE, DEFAULT_MANIFEST, classify_query, classify_query_shadow
        )
        self.assertEqual(report["expected_queries"], 50426)
        self.assertEqual(report["compared_queries"], 50426)
        self.assertEqual(report["mismatch_count"], 0)
        self.assertTrue(report["parity"])


if __name__ == "__main__":
    unittest.main()
