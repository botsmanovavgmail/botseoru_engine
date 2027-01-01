"""Read-only readiness report for the lineage observation-index migration."""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from scripts.storage.observation_catalog import _SHA256_RE
from scripts.storage.partitioned_wordstat import _load_manifest, _sha256


def build_lineage_migration_preflight_report(
    connection: sqlite3.Connection,
    partition_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Describe migration readiness without changing SQLite or partition files.

    A manifest is treated as a local inventory, not proof of remote Release
    authenticity. Callers must restore assets through the strict remote
    restore path before using this report to authorize a migration.
    """
    def table_exists(name: str) -> bool:
        return connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone() is not None

    required_tables = (
        "semantic_expansion_lineage", "semantic_expansion_tasks",
        "observation_partitions", "observation_index",
    )
    missing_tables = [name for name in required_tables if not table_exists(name)]
    if missing_tables:
        return {
            "ready": False,
            "status": "blocked",
            "blockers": [f"missing required table: {name}" for name in missing_tables],
            "inventory": {"missing_tables": missing_tables},
        }

    lineage_rows = connection.execute(
        """SELECT l.task_id, l.parent_keyword_id, l.source_observation_id,
                  l.source_run_id, t.region_id
           FROM semantic_expansion_lineage l
           LEFT JOIN semantic_expansion_tasks t ON t.task_id=l.task_id
           WHERE l.source_observation_id IS NOT NULL
           ORDER BY l.task_id, l.source_observation_id"""
    ).fetchall()
    required_runs = {row[3] for row in lineage_rows if row[3] is not None}
    required_ids = sorted({row[2] for row in lineage_rows})

    missing_observations: list[dict[str, Any]] = []
    incomplete_provenance: list[dict[str, Any]] = []
    provenance_mismatches: list[dict[str, Any]] = []
    missing_task_context: list[dict[str, Any]] = []
    for row in lineage_rows:
        task_id, parent_id, observation_id, source_run, task_region = tuple(row)
        if task_region is None:
            missing_task_context.append({"task_id": task_id, "observation_id": observation_id})
        indexed = connection.execute(
            """SELECT keyword_id, region_id, run_id, partition_id
               FROM observation_index WHERE observation_id=?""",
            (observation_id,),
        ).fetchone()
        if indexed is None:
            missing_observations.append({
                "task_id": task_id, "observation_id": observation_id,
                "source_run_id": source_run,
            })
            continue
        keyword_id, region_id, indexed_run, partition_id = tuple(indexed)
        required_runs.add(indexed_run)
        if not keyword_id or not region_id or not partition_id:
            incomplete_provenance.append({
                "observation_id": observation_id,
                "keyword_id_missing": not bool(keyword_id),
                "region_id_missing": not bool(region_id),
                "partition_id_missing": not bool(partition_id),
            })
        reasons = []
        if keyword_id != parent_id:
            reasons.append("parent_keyword_id")
        if task_region is not None and str(region_id) != str(task_region):
            reasons.append("task_region_id")
        if source_run is not None and indexed_run != source_run:
            reasons.append("source_run_id")
        if reasons:
            provenance_mismatches.append({
                "task_id": task_id, "observation_id": observation_id,
                "fields": reasons,
            })

    catalog_rows = connection.execute(
        """SELECT partition_id, run_id, file_name, schema_version, row_count,
                  sha256, storage_locator
           FROM observation_partitions ORDER BY run_id"""
    ).fetchall()
    catalog_by_run = {row[1]: row for row in catalog_rows}
    required_runs = sorted(required_runs)
    catalog_missing_runs = sorted(set(required_runs) - set(catalog_by_run))
    catalog_incomplete = [
        row[1] for row in catalog_rows
        if not row[0] or not row[2] or not row[6]
        or type(row[3]) is not int or row[3] < 1
        or type(row[4]) is not int or row[4] < 0
        or not isinstance(row[5], str) or _SHA256_RE.fullmatch(row[5]) is None
    ]
    catalog_count_mismatches = []
    incomplete_index_rows = connection.execute(
        """SELECT observation_id FROM observation_index
           WHERE keyword_id IS NULL OR trim(keyword_id)=''
              OR region_id IS NULL OR trim(region_id)=''
              OR partition_id IS NULL OR trim(partition_id)=''
           ORDER BY observation_id LIMIT 50"""
    ).fetchall()
    for row in catalog_rows:
        actual = connection.execute(
            "SELECT COUNT(*) FROM observation_index WHERE partition_id=?", (row[0],)
        ).fetchone()[0]
        if actual != row[4]:
            catalog_count_mismatches.append({
                "run_id": row[1], "expected": row[4], "indexed": actual,
            })
    orphan_index_rows = connection.execute(
        """SELECT i.observation_id FROM observation_index i
           LEFT JOIN observation_partitions p
             ON p.partition_id=i.partition_id AND p.run_id=i.run_id
           WHERE p.partition_id IS NULL LIMIT 20"""
    ).fetchall()

    partition_report: dict[str, Any] = {
        "directory": str(partition_dir) if partition_dir is not None else None,
        "manifest_status": "not_checked" if partition_dir is None else "invalid",
        "manifest_error": None,
        "entries": [],
        "untracked_partition_files": [],
        "catalog_runs_not_in_manifest": [],
        "missing_required_runs": required_runs if partition_dir is None else [],
    }
    manifest_runs: set[str] = set()
    if partition_dir is not None:
        manifest_path = Path(partition_dir) / "manifest.json"
        try:
            if manifest_path.is_symlink() or not manifest_path.is_file():
                raise RuntimeError("Partition manifest must be a regular, non-symlink file")
            manifest = _load_manifest(manifest_path)
            manifest_runs = {entry["run_id"] for entry in manifest["partitions"]}
            partition_report["manifest_status"] = "valid"
            for entry in manifest["partitions"]:
                item = {
                    "run_id": entry["run_id"], "file": entry["file"],
                    "expected_rows": entry["rows"], "expected_sha256": entry["sha256"],
                    "file_status": "missing", "checksum_status": "not_checked",
                    "integrity_status": "not_checked", "catalog_status": "missing",
                    "index_parity_status": "not_checked",
                }
                path = Path(partition_dir) / entry["file"]
                catalog = catalog_by_run.get(entry["run_id"])
                if catalog is not None:
                    matches = (
                        catalog[2] == entry["file"]
                        and catalog[3] == entry["schema_version"]
                        and catalog[4] == entry["rows"]
                        and catalog[5] == entry["sha256"]
                    )
                    item["catalog_status"] = "matched" if matches else "mismatch"
                if path.is_symlink():
                    item["file_status"] = "symlink"
                elif path.is_file():
                    item["file_status"] = "present"
                    digest = _sha256(path)
                    item["checksum_status"] = (
                        "matched" if digest == entry["sha256"] else "mismatch"
                    )
                    if item["checksum_status"] == "matched":
                        try:
                            uri = path.resolve().as_uri() + "?mode=ro"
                            part = sqlite3.connect(uri, uri=True)
                            try:
                                check = part.execute("PRAGMA integrity_check").fetchone()
                                item["integrity_status"] = (
                                    "ok" if check and check[0] == "ok" else "failed"
                                )
                                columns = {r[1] for r in part.execute(
                                    "PRAGMA table_info(keyword_observations)"
                                )}
                                expected_columns = {
                                    "observation_id", "keyword_id", "run_id", "base_phrase",
                                    "region_id", "impressions", "collected_at",
                                    "source_file", "source_row",
                                }
                                rows = part.execute(
                                    """SELECT observation_id, keyword_id, region_id, run_id
                                       FROM keyword_observations"""
                                ).fetchall() if columns == expected_columns else []
                                item["schema_status"] = (
                                    "matched" if columns == expected_columns else "mismatch"
                                )
                                item["row_count_status"] = (
                                    "matched" if len(rows) == entry["rows"] else "mismatch"
                                )
                                item["provenance_status"] = (
                                    "complete" if all(
                                        all(isinstance(v, str) and v.strip() for v in r)
                                        for r in rows
                                    ) and all(r[3] == entry["run_id"] for r in rows)
                                    else "mismatch"
                                )
                                if catalog is not None:
                                    indexed_rows = connection.execute(
                                        """SELECT observation_id, keyword_id, region_id, run_id
                                           FROM observation_index WHERE partition_id=?
                                           ORDER BY observation_id""",
                                        (catalog[0],),
                                    ).fetchall()
                                    partition_rows = sorted(
                                        rows, key=lambda value: value[0]
                                    )
                                    item["index_parity_status"] = (
                                        "matched"
                                        if [tuple(value) for value in indexed_rows]
                                        == [tuple(value) for value in partition_rows]
                                        else "mismatch"
                                    )
                            finally:
                                part.close()
                        except (sqlite3.DatabaseError, OSError) as exc:
                            item["integrity_status"] = "error"
                            item["integrity_error"] = str(exc)
                partition_report["entries"].append(item)
            partition_report["missing_required_runs"] = sorted(
                set(required_runs) - manifest_runs
            )
            lock_names = {
                ".partition-manifest.lock.sqlite",
                ".partition-manifest.lock.sqlite-wal",
                ".partition-manifest.lock.sqlite-shm",
                ".partition-manifest.lock.sqlite-journal",
            }
            expected_entries = {"manifest.json"} | lock_names | {
                entry["file"] for entry in manifest["partitions"]
            }
            for lock_name in lock_names:
                lock_path = Path(partition_dir) / lock_name
                if lock_path.exists() and (lock_path.is_symlink() or not lock_path.is_file()):
                    raise RuntimeError("partition manifest lock path is unsafe")
            actual_entries = {path.name for path in Path(partition_dir).iterdir()}
            # Exact directory inventory matters: SQLite may consult adjacent
            # -wal/-shm/-journal files even when the main database checksum
            # matches the manifest. Reject every undeclared file or directory.
            partition_report["untracked_partition_files"] = sorted(
                actual_entries - expected_entries
            )
            partition_report["catalog_runs_not_in_manifest"] = sorted(
                set(catalog_by_run) - manifest_runs
            )
        except (OSError, RuntimeError, ValueError, sqlite3.DatabaseError) as exc:
            # Any failure while inspecting the inventory invalidates readiness,
            # even if the manifest itself was parsed successfully.
            partition_report["manifest_status"] = "invalid"
            partition_report["manifest_error"] = str(exc)

    fk_rows = connection.execute(
        "PRAGMA foreign_key_list(semantic_expansion_lineage)"
    ).fetchall()
    source_fk_targets = [
        row[2] for row in fk_rows if row[3] == "source_observation_id"
    ]
    fk_target_status = (
        "already_compact" if source_fk_targets == ["observation_index"]
        else "legacy_payload" if source_fk_targets == ["keyword_observations"]
        else "missing_or_ambiguous"
    )
    fk_violations = connection.execute("PRAGMA foreign_key_check").fetchall()

    blockers: list[str] = []
    if missing_observations:
        blockers.append("lineage references observations absent from observation_index")
    if incomplete_provenance:
        blockers.append("observation_index contains incomplete provenance")
    if provenance_mismatches:
        blockers.append("lineage parent/region/source-run provenance does not match")
    if missing_task_context:
        blockers.append("one or more lineage rows have no matching task region")
    if catalog_missing_runs:
        blockers.append("required lineage source runs are absent from partition catalog")
    if catalog_incomplete:
        blockers.append("partition catalog contains incomplete metadata")
    if incomplete_index_rows:
        blockers.append("observation_index contains rows with incomplete keyword/region/partition provenance")
    if catalog_count_mismatches:
        blockers.append("partition catalog row counts do not match observation_index")
    if orphan_index_rows:
        blockers.append("observation_index contains rows without a registered partition")
    if fk_violations:
        blockers.append("database foreign_key_check reports violations")
    if fk_target_status == "missing_or_ambiguous":
        blockers.append("lineage source_observation_id foreign key is missing or ambiguous")
    if partition_dir is not None:
        if partition_report["manifest_status"] != "valid":
            blockers.append("partition manifest is unavailable or invalid")
        if partition_report["missing_required_runs"]:
            blockers.append("partition manifest does not cover every required lineage run")
        if partition_report["untracked_partition_files"]:
            blockers.append("partition directory contains undeclared files or directories")
        if partition_report["catalog_runs_not_in_manifest"]:
            blockers.append("partition catalog contains runs absent from the manifest")
        for item in partition_report["entries"]:
            for key in ("file_status", "checksum_status", "integrity_status",
                        "schema_status", "row_count_status", "provenance_status",
                        "catalog_status", "index_parity_status"):
                if item.get(key) not in (
                    "present", "matched", "ok", "complete"
                ):
                    blockers.append(
                        f"partition {item['run_id']} has {key}={item.get(key)}"
                    )
    else:
        blockers.append("partition files were not checked; provide restored partition_dir")

    return {
        "ready": not blockers,
        "status": "ready" if not blockers else "blocked",
        "blockers": blockers,
        "lineage": {
            "rows_with_source_observation": len(lineage_rows),
            "distinct_source_observations": len(required_ids),
            "required_source_runs": required_runs,
            "missing_observations": missing_observations,
            "incomplete_provenance": incomplete_provenance,
            "provenance_mismatches": provenance_mismatches,
            "missing_task_context": missing_task_context,
        },
        "catalog": {
            "partitions_registered": len(catalog_rows),
            "missing_required_runs": catalog_missing_runs,
            "incomplete_partitions": catalog_incomplete,
            "row_count_mismatches": catalog_count_mismatches,
            "orphan_index_rows": [row[0] for row in orphan_index_rows],
            "incomplete_index_rows": [row[0] for row in incomplete_index_rows],
        },
        "partitions": partition_report,
        "lineage_foreign_key": {
            "target": fk_target_status,
            "targets": source_fk_targets,
        },
        "foreign_key_violations": len(fk_violations),
    }


def main() -> int:
    """CLI entry point; opens the registry strictly read-only."""
    import argparse
    import json
    parser = argparse.ArgumentParser(
        description="Read-only preflight for the lineage observation-index migration"
    )
    parser.add_argument("--database", required=True, help="Path to the restored registry SQLite file")
    parser.add_argument(
        "--partitions",
        help="Path to the locally restored partition directory (including manifest.json)",
    )
    args = parser.parse_args()
    database = Path(args.database).resolve()
    if not database.is_file():
        parser.error(f"registry database does not exist: {database}")
    uri = database.as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True)
    try:
        connection.execute("PRAGMA query_only=ON")
        report = build_lineage_migration_preflight_report(
            connection, args.partitions
        )
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
        return 0 if report["ready"] else 2
    finally:
        connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
