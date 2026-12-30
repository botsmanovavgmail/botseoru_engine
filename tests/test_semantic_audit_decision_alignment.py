from __future__ import annotations

import csv
import unittest
from pathlib import Path

from scripts.planners.semantic_relevance import classify_query


ROOT = Path(__file__).resolve().parents[1]
WORKING_DECISIONS = ROOT / "reports" / "semantic_expansion" / "semantic_expansion_manual_review_decisions_working.csv"
FULL_CORPUS_DECISIONS = ROOT / "reports" / "semantic_expansion" / "semantic_expansion_manual_review_decisions_2026-12-16.csv"
FULL_CORPUS_SOURCE = ROOT / "reports" / "semantic_expansion" / "semantic_expansion_manual_review.csv"

if not all(path.is_file() for path in (
    WORKING_DECISIONS, FULL_CORPUS_DECISIONS, FULL_CORPUS_SOURCE,
)):
    raise unittest.SkipTest("manual-review corpus fixtures are not included in this public engine snapshot")


class SemanticAuditDecisionAlignmentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with WORKING_DECISIONS.open(encoding="utf-8-sig", newline="") as handle:
            cls.rows = list(csv.DictReader(handle, delimiter=";"))

    def test_all_747_rows_have_a_supported_audit_decision(self):
        self.assertEqual(len(self.rows), 948)
        self.assertTrue(all(row["audit_decision"] for row in self.rows))

    def test_brand_decisions_are_recognized_as_brand_segment(self):
        rows = [row for row in self.rows if row["audit_decision"] == "brand"]
        mismatches = []
        for row in rows:
            result = classify_query(row["query"])
            if result["relevance"] != "relevant" or result["segment"] != "brand":
                mismatches.append((row["query"], result))
        self.assertEqual(mismatches, [], msg=f"Brand routing mismatches: {mismatches[:20]}")

    def test_commercial_candidates_remain_relevant(self):
        rows = [row for row in self.rows if row["audit_decision"] == "commercial_catalog_candidate"]
        mismatches = []
        for row in rows:
            result = classify_query(row["query"])
            if result["relevance"] != "relevant":
                mismatches.append((row["query"], result))
        self.assertEqual(mismatches, [], msg=f"Commercial routing mismatches: {mismatches[:20]}")

    def test_informational_candidates_remain_relevant_but_noncommercial(self):
        rows = [row for row in self.rows if row["audit_decision"] == "informational_candidate"]
        self.assertEqual(len(rows), 79)
        for row in rows:
            with self.subTest(query=row["query"]):
                result = classify_query(row["query"])
                self.assertEqual(result["relevance"], "relevant", msg=f"{row['query']}: {result}")
                self.assertEqual(result["intent"], "informational", msg=f"{row['query']}: {result}")

    def test_explicit_exclusions_remain_irrelevant(self):
        rows = [row for row in self.rows if row["audit_decision"] == "exclude_candidate"]
        mismatches = []
        for row in rows:
            result = classify_query(row["query"])
            if result["relevance"] != "irrelevant":
                mismatches.append((row["query"], result))
        self.assertEqual(mismatches, [], msg=f"Exclusion mismatches: {mismatches[:20]}")

    def test_manual_review_rows_remain_uncertain(self):
        rows = [row for row in self.rows if row["audit_decision"] == "manual_review"]
        mismatches = []
        for row in rows:
            result = classify_query(row["query"])
            if result["relevance"] != "uncertain":
                mismatches.append((row["query"], result))
        self.assertEqual(mismatches, [], msg=f"Manual-review mismatches: {mismatches[:20]}")

    def test_navigation_review_rows_remain_uncertain_review_segment(self):
        decisions = {"generic_site_review", "local_navigation_review"}
        rows = [row for row in self.rows if row["audit_decision"] in decisions]
        mismatches = []
        for row in rows:
            result = classify_query(row["query"])
            if result["relevance"] != "uncertain" or result["segment"] != "review":
                mismatches.append((row["query"], row["audit_decision"], result))
        self.assertEqual(mismatches, [], msg=f"Navigation-review mismatches: {mismatches[:20]}")

    def test_service_intent_is_kept_separate_from_ready_made_furniture(self):
        rows = [row for row in self.rows if row["audit_decision"] == "service_intent_review"]
        mismatches = []
        for row in rows:
            result = classify_query(row["query"])
            if result["segment"] != "service":
                mismatches.append((row["query"], result))
        self.assertEqual(mismatches, [], msg=f"Service routing mismatches: {mismatches[:20]}")

    def test_package9_marketplace_and_used_free_boundaries(self):
        excluded = ("мебель на авито", "мебель ozon", "мебель на wildberries", "купить мебель на яндекс маркете", "маленькие кухни на озоне")
        for query in excluded:
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")
        for query in ("кухня гостиная озон", "купить мебель б/у на авито", "мебель бесплатно", "продам мебель"):
            with self.subTest(query=query):
                self.assertEqual(classify_query(query)["relevance"], "irrelevant", msg=f"{query}: {classify_query(query)}")


class FullCorpusManualReviewDecisionIntegrityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with FULL_CORPUS_DECISIONS.open(encoding="utf-8-sig", newline="") as handle:
            cls.decisions = list(csv.DictReader(handle, delimiter=";"))
        with FULL_CORPUS_SOURCE.open(encoding="utf-8-sig", newline="") as handle:
            cls.source_rows = list(csv.DictReader(handle, delimiter=";"))

    def test_all_full_corpus_review_queries_have_one_supported_decision(self):
        queries = [row["query"] for row in self.decisions]
        source_queries = {source["query"] for source in self.source_rows}
        covered = {row["query"] for row in self.decisions if row["query"] in source_queries}
        self.assertEqual(covered, source_queries)
        self.assertEqual(len(set(queries)), len(self.decisions))
        self.assertTrue(all(row["audit_decision"] and row["audit_rationale"] for row in self.decisions))
        allowed = {"manual_review", "local_navigation_review", "commercial", "informational", "exclude"}
        self.assertTrue(all(row["audit_decision"] in allowed for row in self.decisions))

    def test_owner_package11_resolved_decisions_are_recorded_outside_manual_queue(self):
        decisions = {row["audit_decision"] for row in self.decisions}
        self.assertTrue({"commercial", "informational", "exclude"}.issubset(decisions))
        unresolved = {row["query"] for row in self.decisions if row["audit_decision"] in {"manual_review", "local_navigation_review"}}
        resolved = {row["query"] for row in self.decisions if row["audit_decision"] not in {"manual_review", "local_navigation_review"}}
        source = {row["query"] for row in self.source_rows}
        self.assertEqual(unresolved | (resolved & source), source)

    def test_full_corpus_review_decisions_cover_exact_source_query_set(self):
        decision_queries = {row["query"] for row in self.decisions if row["audit_decision"] in {"manual_review", "local_navigation_review"}}
        resolved = {row["query"] for row in self.decisions if row["audit_decision"] not in {"manual_review", "local_navigation_review"}}
        source_queries = {row["query"] for row in self.source_rows}
        self.assertEqual(decision_queries | (resolved & source_queries), source_queries)

    def test_full_corpus_review_routing_counts_follow_source_reason_groups(self):
        counts = {}
        for row in self.decisions:
            decision = row["audit_decision"]
            if decision in {"manual_review", "local_navigation_review"}:
                counts[decision] = counts.get(decision, 0) + 1
        source_queries = {row["query"] for row in self.source_rows}
        expected = {}
        for row in self.decisions:
            if row["query"] in source_queries and row["audit_decision"] in {"manual_review", "local_navigation_review"}:
                expected[row["audit_decision"]] = expected.get(row["audit_decision"], 0) + 1
        self.assertEqual(counts, expected)


class FullCorpusManualReviewClassifierAlignmentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with FULL_CORPUS_DECISIONS.open(encoding="utf-8-sig", newline="") as handle:
            cls.rows = list(csv.DictReader(handle, delimiter=";"))

    def _results_for(self, decisions):
        return [
            (row["query"], row["audit_decision"], classify_query(row["query"]))
            for row in self.rows
            if row["audit_decision"] in decisions
        ]

    def test_manual_review_queries_remain_uncertain(self):
        mismatches = [
            (query, result)
            for query, _, result in self._results_for({"manual_review"})
            if result["relevance"] != "uncertain"
        ]
        self.assertEqual(mismatches, [], msg=f"Full-corpus manual-review mismatches: {mismatches[:20]}")

    def test_navigation_review_queries_remain_review_segment(self):
        mismatches = [
            (query, decision, result)
            for query, decision, result in self._results_for({"local_navigation_review"})
            if result["relevance"] != "uncertain" or result["segment"] != "review"
        ]
        self.assertEqual(mismatches, [], msg=f"Full-corpus navigation mismatches: {mismatches[:20]}")

    def test_resolved_furniture_hardware_purchase_remains_commercial(self):
        query = "фурнитура для мебели купить адреса магазинов"
        result = classify_query(query)
        self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
        self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")

    def test_package10_pc_and_laptop_desktop_phrases_are_excluded(self):
        for query in (
            "рабочий стол пк",
            "рабочий стол ноутбука",
            "клавиатура рабочий стол ноутбука",
        ):
            with self.subTest(query=query):
                result = classify_query(query)
                self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")
                self.assertEqual(result["reason"], "owner_package_10_excluded_computer_desktop", msg=f"{query}: {result}")

    def test_seller_intent_is_not_misclassified_as_buyer_demand(self):
        query = "авито мебель продам москва"
        result = classify_query(query)
        self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")


class FullCorpusManualReviewShadowClassifierAlignmentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from scripts.planners.semantic_relevance_shadow import classify_query_shadow

        cls.classifier = staticmethod(classify_query_shadow)
        with FULL_CORPUS_DECISIONS.open(encoding="utf-8-sig", newline="") as handle:
            cls.rows = list(csv.DictReader(handle, delimiter=";"))

    def _results_for(self, decisions):
        return [
            (row["query"], row["audit_decision"], self.classifier(row["query"]))
            for row in self.rows
            if row["audit_decision"] in decisions
        ]

    def test_shadow_manual_review_queries_remain_uncertain(self):
        mismatches = [
            (query, result)
            for query, _, result in self._results_for({"manual_review"})
            if result["relevance"] != "uncertain"
        ]
        self.assertEqual(mismatches, [], msg=f"Shadow manual-review mismatches: {mismatches[:20]}")

    def test_shadow_navigation_queries_remain_in_review_segment(self):
        mismatches = [
            (query, decision, result)
            for query, decision, result in self._results_for({"local_navigation_review"})
            if result["relevance"] != "uncertain" or result["segment"] != "review"
        ]
        self.assertEqual(mismatches, [], msg=f"Shadow navigation mismatches: {mismatches[:20]}")

    def test_shadow_seller_intent_is_not_buyer_demand(self):
        query = "авито мебель продам москва"
        result = self.classifier(query)
        self.assertEqual(result["relevance"], "irrelevant", msg=f"{query}: {result}")

    def test_shadow_hardware_purchase_is_commercial_research(self):
        query = "фурнитура для мебели купить адреса магазинов"
        result = self.classifier(query)
        self.assertEqual(result["relevance"], "relevant", msg=f"{query}: {result}")
        self.assertEqual(result["intent"], "commercial_research", msg=f"{query}: {result}")
