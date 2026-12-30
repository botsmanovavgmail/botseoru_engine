from __future__ import annotations

import unittest

from scripts.storage.task_release_inventory import classify_task_release_inventory
from scripts.storage.task_release_namespace import (
    resolve_task_namespace_from_inventory,
    task_id_digest,
    v2_intent_run_id,
    v2_result_run_id,
)


class V2TaskNamespaceResolutionTests(unittest.TestCase):
    def pending_v2_report(self, task_id="EXP-42"):
        return {
            "read_only": True,
            "inventory_status": "blocked",
            "ambiguous_legacy_tags": [],
            "invalid_task_tags": [],
            "legacy_and_v2_tasks": [{
                "namespace": "v2",
                "task_id": None,
                "task_id_sha256": task_id_digest(task_id),
                "intent_tags": [f"wordstat-{v2_intent_run_id(task_id)}"],
                "result_tags": [],
                "status": "v2_ambiguous_paid_attempt_no_result",
            }],
        }

    def test_v2_tag_prefix_is_disjoint_from_legacy_and_inventory_recognizes_it(self):
        task_id = "EXP-42"
        tag = f"wordstat-{v2_intent_run_id(task_id)}"
        self.assertFalse(tag.startswith("wordstat-TASK-"))
        report = classify_task_release_inventory(
            [{
                "id": 1,
                "tag_name": tag,
                "draft": False,
                "prerelease": False,
                "assets": [],
            }],
            [{
                "ref": f"refs/tags/{tag}",
                "object": {"sha": "a" * 40, "type": "commit"},
            }],
        )
        self.assertEqual(report["inventory_status"], "blocked")
        resolved = resolve_task_namespace_from_inventory(task_id, report)
        self.assertEqual(resolved["status"], "v2_payload_validation_required")

    def test_owner_can_resolve_its_only_pending_v2_intent(self):
        report = self.pending_v2_report()
        result = resolve_task_namespace_from_inventory("EXP-42", report)
        self.assertEqual(result["status"], "v2_payload_validation_required")
        self.assertEqual(
            result["intent_tags"],
            [f"wordstat-{v2_intent_run_id('EXP-42')}"],
        )
        self.assertEqual(result["result_tags"], [])

    def test_unrelated_pending_v2_task_does_not_block_independent_task(self):
        report = self.pending_v2_report("OTHER-1")
        result = resolve_task_namespace_from_inventory("EXP-42", report)
        self.assertEqual(result["status"], "absent_from_complete_inventory")

    def test_completed_v2_task_resolves_while_another_v2_attempt_is_pending(self):
        report = self.pending_v2_report("OTHER-1")
        report["legacy_and_v2_tasks"].append({
            "namespace": "v2",
            "task_id": None,
            "task_id_sha256": task_id_digest("EXP-42"),
            "intent_tags": [f"wordstat-{v2_intent_run_id('EXP-42')}"],
            "result_tags": [f"wordstat-{v2_result_run_id('EXP-42')}"],
            "status": "v2_pair_requires_payload_validation",
        })
        result = resolve_task_namespace_from_inventory("EXP-42", report)
        self.assertEqual(result["status"], "v2_payload_validation_required")
        self.assertEqual(result["result_tags"], [f"wordstat-{v2_result_run_id('EXP-42')}"])

    def test_legacy_ambiguity_is_never_overridden_by_pending_v2_rule(self):
        report = self.pending_v2_report()
        report["ambiguous_legacy_tags"] = [{
            "tag": "wordstat-TASK-INTENT-EXP-42",
            "candidates": [
                {"role": "intent", "task_id": "EXP-42"},
                {"role": "result", "task_id": "INTENT-EXP-42"},
            ],
        }]
        result = resolve_task_namespace_from_inventory("EXP-42", report)
        self.assertEqual(result["status"], "ambiguous_legacy_namespace")


if __name__ == "__main__":
    unittest.main()
