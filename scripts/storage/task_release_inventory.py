"""Read-only inventory and classification of durable task Releases.

The inventory is a namespace-level gate, not proof that a task can be
recovered. A caller must still restore each intent/result through the strict
task_result_store validators before treating any CSV as recoverable.
"""
from __future__ import annotations

import json
import re
import subprocess
from collections import defaultdict
from typing import Callable

from scripts.storage.task_release_namespace import classify_legacy_tag

_TASK_PREFIXES = ("wordstat-TASK-", "wordstat-TASKV2-")
_V2_INTENT = re.compile(r"^wordstat-TASKV2-INTENT-([0-9a-f]{64})$")
_V2_RESULT = re.compile(r"^wordstat-TASKV2-RESULT-([0-9a-f]{64})$")


def _task_tag(tag: str) -> bool:
    return isinstance(tag, str) and tag.startswith(_TASK_PREFIXES)


def classify_task_release_inventory(
    release_items: list[dict], ref_names: list[str | dict],
) -> dict:
    """Classify a complete normalized Release/ref inventory without I/O.

    Release/ref parity is required for every task namespace tag. Legacy
    ambiguous tags are never assigned to a task. V2 tags are correlated only
    by role and full digest; the task ID must later be read from and verified
    against the Release payload.
    """
    if not isinstance(release_items, list) or not isinstance(ref_names, list):
        raise ValueError("task Release inventory inputs must be lists")

    releases: dict[str, dict] = {}
    for item in release_items:
        if not isinstance(item, dict):
            raise RuntimeError("GitHub task Release inventory entry is malformed")
        tag = item.get("tag_name")
        if not isinstance(tag, str) or not tag:
            raise RuntimeError("GitHub task Release is missing tag_name")
        if not _task_tag(tag):
            continue
        if tag in releases:
            raise RuntimeError(f"duplicate task Release tag in paginated inventory: {tag}")
        if type(item.get("draft")) is not bool or type(item.get("prerelease")) is not bool:
            raise RuntimeError(f"task Release publication state is malformed: {tag}")
        if item["draft"] or item["prerelease"]:
            raise RuntimeError(f"task Release is not published: {tag}")
        release_id = item.get("id")
        if type(release_id) is not int or release_id <= 0:
            raise RuntimeError(f"task Release ID is malformed: {tag}")
        raw_assets = item.get("assets")
        if not isinstance(raw_assets, list):
            raise RuntimeError(f"task Release asset inventory is malformed: {tag}")
        asset_names: set[str] = set()
        asset_ids: set[int] = set()
        asset_identities: list[dict] = []
        for asset in raw_assets:
            if not isinstance(asset, dict):
                raise RuntimeError(f"task Release asset entry is malformed: {tag}")
            asset_id = asset.get("id")
            asset_name = asset.get("name")
            asset_size = asset.get("size")
            asset_state = asset.get("state")
            asset_digest = asset.get("digest")
            asset_updated_at = asset.get("updated_at")
            if type(asset_id) is not int or asset_id <= 0:
                raise RuntimeError(f"task Release asset ID is malformed: {tag}")
            if not isinstance(asset_name, str) or not asset_name:
                raise RuntimeError(f"task Release asset name is malformed: {tag}")
            if type(asset_size) is not int or asset_size < 0:
                raise RuntimeError(f"task Release asset size is malformed: {tag}")
            if not isinstance(asset_state, str) or not asset_state:
                raise RuntimeError(f"task Release asset state is malformed: {tag}")
            if asset_digest is not None and (
                not isinstance(asset_digest, str)
                or re.fullmatch(r"sha256:[0-9a-f]{64}", asset_digest) is None
            ):
                raise RuntimeError(f"task Release asset digest is malformed: {tag}")
            if asset_updated_at is not None and (
                not isinstance(asset_updated_at, str) or not asset_updated_at
            ):
                raise RuntimeError(f"task Release asset updated_at is malformed: {tag}")
            if asset_id in asset_ids or asset_name in asset_names:
                raise RuntimeError(f"duplicate task Release asset identity: {tag}")
            asset_ids.add(asset_id)
            asset_names.add(asset_name)
            asset_identities.append({
                "asset_id": asset_id,
                "name": asset_name,
                "size": asset_size,
                "digest": asset_digest,
                "state": asset_state,
                "updated_at": asset_updated_at,
            })
        item = dict(item)
        item["_normalized_asset_identities"] = sorted(
            asset_identities, key=lambda entry: (entry["name"], entry["asset_id"])
        )
        releases[tag] = item

    refs: set[str] = set()
    ref_identities: dict[str, dict] = {}
    for ref in ref_names:
        if isinstance(ref, str):
            ref_name = ref
            object_sha = None
            object_type = None
        elif isinstance(ref, dict):
            ref_name = ref.get("ref")
            obj = ref.get("object")
            if not isinstance(obj, dict):
                raise RuntimeError("Git tag-ref object identity is malformed")
            object_sha = obj.get("sha")
            object_type = obj.get("type")
            if not isinstance(object_sha, str) or not re.fullmatch(r"[0-9a-f]{40,64}", object_sha):
                raise RuntimeError("Git tag-ref object SHA is malformed")
            if not isinstance(object_type, str) or not object_type:
                raise RuntimeError("Git tag-ref object type is malformed")
        else:
            raise RuntimeError("Git tag-ref inventory entry is malformed")
        if not isinstance(ref_name, str) or not ref_name.startswith("refs/tags/"):
            raise RuntimeError("Git tag-ref inventory entry is malformed")
        tag = ref_name[len("refs/tags/"):]
        if _task_tag(tag):
            if tag in refs:
                raise RuntimeError(f"duplicate task Git tag ref in paginated inventory: {tag}")
            refs.add(tag)
            ref_identities[tag] = {"object_sha": object_sha, "object_type": object_type}

    release_tags = set(releases)
    if release_tags != refs:
        missing_refs = sorted(release_tags - refs)
        missing_releases = sorted(refs - release_tags)
        raise RuntimeError(
            "task Release/tag-ref inventory mismatch; "
            f"missing_refs={missing_refs}, missing_releases={missing_releases}"
        )

    legacy: dict[str, dict] = {}
    v2: dict[str, dict] = defaultdict(lambda: {"intent": [], "result": []})
    invalid: list[str] = []
    ambiguous: list[dict] = []

    for tag in sorted(release_tags):
        match_intent = _V2_INTENT.fullmatch(tag)
        match_result = _V2_RESULT.fullmatch(tag)
        if match_intent:
            v2[match_intent.group(1)]["intent"].append(tag)
            continue
        if match_result:
            v2[match_result.group(1)]["result"].append(tag)
            continue
        if "-V2-" in tag:
            invalid.append(tag)
            continue
        classification = classify_legacy_tag(tag)
        if classification["status"] == "ambiguous":
            ambiguous.append({"tag": tag, "candidates": classification["candidates"]})
        elif classification["status"] == "unique":
            candidate = classification["candidates"][0]
            key = candidate["task_id"]
            entry = legacy.setdefault(key, {"intent": [], "result": []})
            entry[candidate["role"]].append(tag)
        else:
            invalid.append(tag)

    tasks: list[dict] = []
    for task_id, roles in sorted(legacy.items()):
        if len(roles["intent"]) > 1 or len(roles["result"]) > 1:
            status = "duplicate_legacy_role"
        elif roles["intent"] and roles["result"]:
            status = "legacy_pair_requires_payload_validation"
        elif roles["intent"]:
            status = "legacy_ambiguous_paid_attempt_no_result"
        else:
            status = "legacy_result_without_intent"
        tasks.append({
            "namespace": "legacy", "task_id": task_id,
            "intent_tags": roles["intent"], "result_tags": roles["result"],
            "status": status,
        })

    for digest, roles in sorted(v2.items()):
        if len(roles["intent"]) > 1 or len(roles["result"]) > 1:
            status = "duplicate_v2_role"
        elif roles["intent"] and roles["result"]:
            status = "v2_pair_requires_payload_validation"
        elif roles["intent"]:
            status = "v2_ambiguous_paid_attempt_no_result"
        else:
            status = "v2_result_without_intent"
        tasks.append({
            "namespace": "v2", "task_id": None, "task_id_sha256": digest,
            "intent_tags": roles["intent"], "result_tags": roles["result"],
            "status": status,
        })

    release_identities = [
        {
            "tag": tag,
            "release_id": releases[tag]["id"],
            "tag_object_sha": ref_identities[tag]["object_sha"],
            "tag_object_type": ref_identities[tag]["object_type"],
            "assets": releases[tag]["_normalized_asset_identities"],
        }
        for tag in sorted(release_tags)
    ]

    return {
        "schema_version": 3,
        "read_only": True,
        "release_tag_count": len(release_tags),
        "release_identities": release_identities,
        "legacy_and_v2_tasks": tasks,
        "ambiguous_legacy_tags": ambiguous,
        "invalid_task_tags": invalid,
        "inventory_status": (
            "blocked" if ambiguous or invalid
            or any(
                item["status"].endswith("without_intent")
                or item["status"].endswith("without_result")
                or item["status"].startswith("duplicate_")
                or item["status"].endswith("no_result")
                for item in tasks
            )
            else "payload_validation_required"
        ),
        "limitations": [
            "Asset identity snapshots bind Release asset IDs, names, sizes, digests, states, and update timestamps; payload validators still verify downloaded bytes.",
            "No task ID is inferred from a V2 digest.",
            "Every candidate must be restored through strict intent/result validators.",
            "An incomplete intent represents an ambiguous paid attempt and must not be recollected automatically.",
        ],
    }


def fetch_task_release_inventory(
    repo: str, runner: Callable = subprocess.run,
) -> dict:
    """Fetch complete paginated GitHub inventories; never mutate Releases or refs."""
    if not isinstance(repo, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo):
        raise ValueError("repo must be an owner/name repository")
    release_raw = runner(
        ["gh", "api", "--paginate", "--slurp",
         f"repos/{repo}/releases?per_page=100"],
        check=True, capture_output=True, text=True,
    ).stdout
    refs_raw = runner(
        ["gh", "api", "--paginate", "--slurp",
         f"repos/{repo}/git/matching-refs/tags/wordstat-TASK"],
        check=True, capture_output=True, text=True,
    ).stdout
    try:
        release_pages = json.loads(release_raw)
        ref_pages = json.loads(refs_raw)
    except (json.JSONDecodeError, TypeError) as exc:
        raise RuntimeError("GitHub returned malformed paginated task inventory") from exc
    if not isinstance(release_pages, list) or not isinstance(ref_pages, list):
        raise RuntimeError("GitHub task inventory response is not a page list")

    release_items: list[dict] = []
    ref_names: list[str | dict] = []
    for page in release_pages:
        if not isinstance(page, list):
            raise RuntimeError("GitHub Release inventory page is malformed")
        release_items.extend(page)
    for page in ref_pages:
        if not isinstance(page, list):
            raise RuntimeError("Git tag-ref inventory page is malformed")
        for item in page:
            if not isinstance(item, dict) or not isinstance(item.get("ref"), str):
                raise RuntimeError("Git tag-ref inventory entry is malformed")
            ref_names.append(item)

    report = classify_task_release_inventory(release_items, ref_names)
    report["repository"] = repo
    report["source"] = "complete_paginated_github_release_and_tag_ref_inventory"
    return report
