"""Fail-closed comparison of partition Releases, Git tag refs, and registry catalog."""
from __future__ import annotations

import re
import sqlite3
from collections.abc import Iterable

_PARTITION_TAG = re.compile(r"^wordstat-([A-Za-z0-9][A-Za-z0-9_.-]{0,119})$")


def verify_partition_release_inventory(
    connection: sqlite3.Connection,
    repo: str,
    release_tags: Iterable[str],
    git_tag_refs: Iterable[str],
    *,
    allowed_orphan_tags: Iterable[str] = (),
) -> dict:
    """Require exact Release/ref/catalog parity; performs no remote calls or writes.

    Callers must supply complete, fully paginated inventories from the same
    repository. An inventory retrieval error must be propagated, never mapped
    to an empty list.
    """
    if connection.in_transaction:
        raise RuntimeError("partition Release inventory check requires no active transaction")
    if not isinstance(repo, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo):
        raise ValueError("repo must be owner/name")

    catalog_columns = {row[1] for row in connection.execute(
        "PRAGMA table_info(observation_partitions)"
    )}
    required = {"run_id", "storage_locator"}
    if not required.issubset(catalog_columns):
        raise RuntimeError("registry partition catalog is unavailable or malformed")

    catalog_rows = connection.execute(
        "SELECT run_id, storage_locator FROM observation_partitions ORDER BY run_id"
    ).fetchall()
    expected: dict[str, str] = {}
    for run_id, locator in catalog_rows:
        if not isinstance(run_id, str) or not run_id or not _PARTITION_TAG.fullmatch("wordstat-" + run_id):
            raise RuntimeError("registry contains an invalid partition run_id")
        tag = "wordstat-" + run_id
        if tag in expected:
            raise RuntimeError("registry contains duplicate partition tags")
        if locator != f"gh://{repo}/releases/tag/{tag}":
            raise RuntimeError(f"registry storage locator mismatch for {run_id}")
        expected[tag] = run_id

    def normalize_tags(values: Iterable[str], *, refs: bool) -> set[str]:
        result: set[str] = set()
        for value in values:
            if not isinstance(value, str) or not value:
                raise RuntimeError("remote partition inventory contains an invalid tag")
            prefix = "refs/tags/" if refs else ""
            if refs:
                if not value.startswith(prefix):
                    continue
                tag = value[len(prefix):]
            else:
                tag = value
            if tag.startswith("wordstat-"):
                if not _PARTITION_TAG.fullmatch(tag):
                    raise RuntimeError(f"malformed partition tag: {tag}")
                if tag in result:
                    raise RuntimeError(f"duplicate partition inventory tag: {tag}")
                result.add(tag)
        return result

    releases = normalize_tags(release_tags, refs=False)
    refs = normalize_tags(git_tag_refs, refs=True)
    if releases != refs:
        raise RuntimeError(
            "partition Release/tag-ref inventory mismatch"
            + f"; release_without_ref={sorted(releases - refs)[:10]}"
            + f"; ref_without_release={sorted(refs - releases)[:10]}"
        )
    allowed: set[str] = set()
    for tag in allowed_orphan_tags:
        if not isinstance(tag, str) or not _PARTITION_TAG.fullmatch(tag):
            raise RuntimeError("allowlisted orphan partition tag is invalid")
        if tag in allowed:
            raise RuntimeError("allowlisted orphan partition tag is duplicated")
        allowed.add(tag)
    remote_orphans = releases - set(expected)
    missing_remote = set(expected) - releases
    if remote_orphans != allowed or missing_remote:
        raise RuntimeError(
            "partition remote/catalog inventory mismatch"
            + f"; remote_without_catalog={sorted(remote_orphans)[:10]}"
            + f"; catalog_without_remote={sorted(missing_remote)[:10]}"
            + f"; allowlisted_orphans={sorted(allowed)[:10]}"
        )
    return {
        "partition_releases_checked": len(releases),
        "catalog_partitions_checked": len(expected),
        "allowlisted_orphans_checked": len(allowed),
    }
