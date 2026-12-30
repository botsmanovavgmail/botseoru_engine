from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from scripts.storage.partitioned_wordstat import (
    connect_partitioned_observations,
    export_run_partition,
    populate_partitioned_observations,
)
from scripts.storage.observation_catalog import (
    ensure_catalog_schema,
    reconcile_partition_catalog,
)


class PartitionedWordstatStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "source.sqlite"
        connection = sqlite3.connect(self.source)
        connection.execute(
            """CREATE TABLE keywords (
                keyword_id TEXT PRIMARY KEY,
                normalized_query TEXT NOT NULL,
                display_query TEXT NOT NULL
            )"""
        )
        connection.executemany(
            "INSERT INTO keywords VALUES (?, ?, ?)",
            [("kw-1", "стол", "Стол"), ("kw-2", "столик", "Столик"), ("kw-3", "кухня", "Кухня")],
        )
        connection.execute(
            """CREATE TABLE keyword_observations (
                observation_id TEXT PRIMARY KEY,
                keyword_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                base_phrase TEXT NOT NULL,
                region_id TEXT NOT NULL,
                impressions INTEGER NOT NULL,
                collected_at TEXT NOT NULL,
                source_file TEXT,
                source_row INTEGER
            )"""
        )
        connection.executemany(
            "INSERT INTO keyword_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("obs-1", "kw-1", "run-A", "стол", "225", 100, "2026-12-18T10:00:00Z", "a.csv", 2),
                ("obs-2", "kw-2", "run-A", "стол", "225", 50, "2026-12-18T10:00:00Z", "a.csv", 3),
                ("obs-3", "kw-3", "run-B", "кухня", "225", 25, "2026-12-18T11:00:00Z", "b.csv", 2),
            ],
        )
        connection.commit()
        connection.close()
        self.partitions = self.root / "partitions"

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_exports_only_requested_run_and_keeps_source_unchanged(self) -> None:
        entry = export_run_partition(self.source, self.partitions, "run-A")
        self.assertEqual(entry["rows"], 2)

        source = sqlite3.connect(self.source)
        self.assertEqual(
            source.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0],
            3,
        )
        source.close()

        with connect_partitioned_observations(self.partitions) as db:
            rows = db.execute(
                "SELECT observation_id FROM keyword_observations ORDER BY observation_id"
            ).fetchall()
        self.assertEqual([row["observation_id"] for row in rows], ["obs-1", "obs-2"])

    def test_concurrent_exports_preserve_all_manifest_entries(self) -> None:
        import threading

        start = threading.Barrier(3)
        results = {}
        errors = []

        def export(run_id: str) -> None:
            try:
                start.wait(timeout=5)
                results[run_id] = export_run_partition(
                    self.source, self.partitions, run_id,
                )
            except Exception as exc:
                errors.append(exc)

        workers = [
            threading.Thread(target=export, args=("run-A",)),
            threading.Thread(target=export, args=("run-B",)),
        ]
        for worker in workers:
            worker.start()
        start.wait(timeout=5)
        for worker in workers:
            worker.join(timeout=15)

        self.assertFalse(any(worker.is_alive() for worker in workers))
        self.assertEqual(errors, [])
        self.assertEqual(set(results), {"run-A", "run-B"})
        manifest = json.loads((self.partitions / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(
            {entry["run_id"] for entry in manifest["partitions"]},
            {"run-A", "run-B"},
        )
        with connect_partitioned_observations(self.partitions) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0],
                3,
            )

    def test_multiple_runs_are_union_readable(self) -> None:
        export_run_partition(self.source, self.partitions, "run-A")
        export_run_partition(self.source, self.partitions, "run-B")
        with connect_partitioned_observations(self.partitions) as db:
            count = db.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0]
        self.assertEqual(count, 3)

    def test_partition_rows_can_join_to_canonical_registry(self) -> None:
        export_run_partition(self.source, self.partitions, "run-A")
        with connect_partitioned_observations(self.partitions, registry_db=self.source) as db:
            rows = db.execute(
                """SELECT o.observation_id, k.display_query
                   FROM keyword_observations o
                   JOIN registry.keywords k ON k.keyword_id = o.keyword_id
                   ORDER BY o.observation_id"""
            ).fetchall()
        self.assertEqual(
            [(row["observation_id"], row["display_query"]) for row in rows],
            [("obs-1", "Стол"), ("obs-2", "Столик")],
        )

    def test_reader_exposes_registry_tables_under_legacy_names_read_only(self) -> None:
        export_run_partition(self.source, self.partitions, "run-A")

        with connect_partitioned_observations(
            self.partitions, registry_db=self.source
        ) as db:
            keyword = db.execute(
                "SELECT display_query FROM keywords WHERE keyword_id='kw-1'"
            ).fetchone()
            self.assertEqual(keyword["display_query"], "Стол")
            with self.assertRaises(sqlite3.OperationalError):
                db.execute(
                    "UPDATE keywords SET display_query='Изменено' WHERE keyword_id='kw-1'"
                )

        check = sqlite3.connect(self.source)
        try:
            self.assertEqual(
                check.execute(
                    "SELECT display_query FROM keywords WHERE keyword_id='kw-1'"
                ).fetchone()[0],
                "Стол",
            )
        finally:
            check.close()

    def test_sanitized_run_id_collisions_get_distinct_partition_files(self) -> None:
        # Both values sanitize to "run-A"; the raw-ID digest must disambiguate them.
        connection = sqlite3.connect(self.source)
        connection.execute(
            "INSERT INTO keyword_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("obs-4", "kw-1", "run/A", "стол", "225", 10, "2026-12-18T12:00:00Z", "c.csv", 2),
        )
        connection.execute(
            "INSERT INTO keyword_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("obs-5", "kw-2", "run?A", "столик", "225", 20, "2026-12-18T12:00:00Z", "d.csv", 2),
        )
        connection.commit()
        connection.close()

        first = export_run_partition(self.source, self.partitions, "run/A")
        second = export_run_partition(self.source, self.partitions, "run?A")
        self.assertNotEqual(first["file"], second["file"])
        with connect_partitioned_observations(self.partitions) as db:
            rows = db.execute(
                "SELECT observation_id FROM keyword_observations ORDER BY observation_id"
            ).fetchall()
        self.assertEqual([row["observation_id"] for row in rows], ["obs-4", "obs-5"])

    def test_many_partitions_use_bounded_attachments(self) -> None:
        connection = sqlite3.connect(self.source)
        for index in range(15):
            run_id = f"many-{index:02d}"
            connection.execute(
                "INSERT INTO keyword_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    f"obs-many-{index:02d}", "kw-1", run_id, "стол", "225",
                    index, "2026-12-18T12:00:00Z", "many.csv", index + 2,
                ),
            )
        connection.commit()
        connection.close()

        for index in range(15):
            export_run_partition(self.source, self.partitions, f"many-{index:02d}")

        # The reader opens each partition independently; only the optional
        # registry is attached, regardless of how many partition files exist.
        with connect_partitioned_observations(
            self.partitions, registry_db=self.source
        ) as db:
            rows = db.execute(
                """SELECT COUNT(*) AS n, SUM(o.impressions) AS total
                   FROM keyword_observations o
                   JOIN registry.keywords k ON k.keyword_id = o.keyword_id"""
            ).fetchone()
        self.assertEqual(rows["n"], 15)
        self.assertEqual(rows["total"], sum(range(15)))

    def test_loader_uses_existing_connection_without_committing_caller_transaction(self) -> None:
        connection = sqlite3.connect(self.source)
        connection.row_factory = sqlite3.Row
        export_run_partition(self.source, self.partitions, "run-A")

        connection.execute("BEGIN")
        connection.execute(
            "UPDATE keywords SET display_query=? WHERE keyword_id=?",
            ("Незакоммиченное изменение", "kw-1"),
        )
        loaded = populate_partitioned_observations(connection, self.partitions)
        self.assertEqual(loaded, 2)
        self.assertTrue(connection.in_transaction)
        row = connection.execute(
            """SELECT k.display_query
               FROM keyword_observations o
               JOIN keywords k ON k.keyword_id=o.keyword_id
               WHERE o.observation_id='obs-1'"""
        ).fetchone()
        self.assertEqual(row["display_query"], "Незакоммиченное изменение")

        connection.rollback()
        persisted = connection.execute(
            "SELECT display_query FROM keywords WHERE keyword_id='kw-1'"
        ).fetchone()[0]
        self.assertEqual(persisted, "Стол")
        self.assertIsNone(connection.execute(
            "SELECT 1 FROM sqlite_temp_master WHERE name='keyword_observations'"
        ).fetchone())
        connection.close()

    def test_reader_uses_disk_backed_main_and_temp_storage(self) -> None:
        export_run_partition(self.source, self.partitions, "run-A")

        with connect_partitioned_observations(self.partitions) as db:
            main_path = db.execute(
                "PRAGMA database_list"
            ).fetchone()["file"]
            temp_store = db.execute("PRAGMA temp_store").fetchone()[0]
            temp_table = db.execute(
                "SELECT name FROM sqlite_temp_master "
                "WHERE type='table' AND name='keyword_observations'"
            ).fetchone()

            self.assertTrue(main_path)
            self.assertNotEqual(main_path, ":memory:")
            self.assertEqual(temp_store, 1, "TEMP tables must use file-backed storage")
            self.assertIsNotNone(temp_table)
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0],
                2,
            )

    def test_large_partition_corpus_is_readable_without_memory_temp_store(self) -> None:
        connection = sqlite3.connect(self.source)
        for partition_index in range(8):
            run_id = f"bulk-{partition_index:02d}"
            connection.executemany(
                "INSERT INTO keyword_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        f"obs-{partition_index:02d}-{row_index:05d}",
                        "kw-1",
                        run_id,
                        "стол",
                        "225",
                        row_index,
                        "2026-12-18T12:00:00Z",
                        "bulk.csv",
                        row_index + 2,
                    )
                    for row_index in range(1500)
                ],
            )
        connection.commit()
        connection.close()

        for partition_index in range(8):
            export_run_partition(
                self.source, self.partitions, f"bulk-{partition_index:02d}",
                batch_size=37,
            )

        with connect_partitioned_observations(self.partitions) as db:
            self.assertEqual(db.execute("PRAGMA temp_store").fetchone()[0], 1)
            row = db.execute(
                "SELECT COUNT(*) AS n, SUM(impressions) AS total "
                "FROM keyword_observations"
            ).fetchone()

        self.assertEqual(row["n"], 8 * 1500)
        self.assertEqual(row["total"], 8 * sum(range(1500)))

    def test_export_rejects_non_positive_batch_size(self) -> None:
        with self.assertRaisesRegex(ValueError, "batch_size"):
            export_run_partition(
                self.source, self.partitions, "run-A", batch_size=0
            )


    def test_duplicate_observation_id_across_partitions_is_rejected(self) -> None:
        export_run_partition(self.source, self.partitions, "run-A")
        export_run_partition(self.source, self.partitions, "run-B")

        manifest_path = self.partitions / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        entry = next(item for item in manifest["partitions"] if item["run_id"] == "run-B")
        partition_path = self.partitions / entry["file"]
        partition = sqlite3.connect(partition_path)
        partition.execute(
            "UPDATE keyword_observations SET observation_id='obs-1' "
            "WHERE observation_id='obs-3'"
        )
        partition.commit()
        partition.close()

        entry["sha256"] = hashlib.sha256(partition_path.read_bytes()).hexdigest()
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )

        with self.assertRaises(sqlite3.IntegrityError):
            with connect_partitioned_observations(self.partitions):
                pass

    def test_partition_reader_rejects_rows_from_another_run(self) -> None:
        entry = export_run_partition(self.source, self.partitions, "run-A")
        partition_path = self.partitions / entry["file"]
        partition = sqlite3.connect(partition_path)
        partition.execute(
            "UPDATE keyword_observations SET run_id='run-B' WHERE observation_id='obs-1'"
        )
        partition.commit()
        partition.close()

        manifest_path = self.partitions / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["partitions"][0]["sha256"] = hashlib.sha256(
            partition_path.read_bytes()
        ).hexdigest()
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )

        with self.assertRaisesRegex(RuntimeError, "run_id mismatch"):
            with connect_partitioned_observations(self.partitions):
                pass

    def test_checksum_mismatch_is_rejected(self) -> None:
        export_run_partition(self.source, self.partitions, "run-A")
        partition = next(self.partitions.glob("wordstat-*.sqlite"))
        partition.write_bytes(partition.read_bytes() + b"corruption")
        with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
            with connect_partitioned_observations(self.partitions):
                pass

    def test_malformed_manifest_fails_before_export_writes_partition(self) -> None:
        self.partitions.mkdir(parents=True)
        manifest_path = self.partitions / "manifest.json"
        manifest_path.write_text("{not-json", encoding="utf-8")

        with self.assertRaisesRegex(RuntimeError, "Invalid partition manifest"):
            export_run_partition(self.source, self.partitions, "run-A")

        self.assertEqual(list(self.partitions.glob("wordstat-*.sqlite")), [])

    def test_duplicate_manifest_run_id_is_rejected_before_reader_load(self) -> None:
        entry = export_run_partition(self.source, self.partitions, "run-A")
        manifest_path = self.partitions / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["partitions"].append(dict(entry))
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )

        with self.assertRaisesRegex(RuntimeError, "Duplicate run_id"):
            with connect_partitioned_observations(self.partitions):
                pass

    def test_duplicate_manifest_filename_is_rejected(self) -> None:
        first = export_run_partition(self.source, self.partitions, "run-A")
        second = export_run_partition(self.source, self.partitions, "run-B")
        manifest_path = self.partitions / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["partitions"][1]["file"] = first["file"]
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )

        with self.assertRaisesRegex(RuntimeError, "mismatched partition filename|Duplicate partition filename"):
            with connect_partitioned_observations(self.partitions):
                pass

    def test_existing_partition_is_not_replaced_by_changed_run_content(self) -> None:
        original = export_run_partition(self.source, self.partitions, "run-A")
        partition_path = self.partitions / original["file"]
        original_bytes = partition_path.read_bytes()

        source = sqlite3.connect(self.source)
        source.execute(
            "UPDATE keyword_observations SET impressions=999 WHERE observation_id='obs-1'"
        )
        source.commit()
        source.close()

        with self.assertRaisesRegex(RuntimeError, "Refusing to overwrite"):
            export_run_partition(self.source, self.partitions, "run-A")

        self.assertEqual(partition_path.read_bytes(), original_bytes)
        manifest = json.loads(
            (self.partitions / "manifest.json").read_text(encoding="utf-8")
        )
        self.assertEqual(manifest["partitions"][0]["sha256"], original["sha256"])
        with connect_partitioned_observations(self.partitions) as db:
            self.assertEqual(
                db.execute(
                    "SELECT impressions FROM keyword_observations "
                    "WHERE observation_id='obs-1'"
                ).fetchone()[0],
                100,
            )

    def test_manifest_failure_leaves_safe_orphan_and_identical_retry_recovers(self) -> None:
        from scripts.storage import partitioned_wordstat

        with patch.object(
            partitioned_wordstat,
            "_write_manifest_atomically",
            side_effect=OSError("simulated manifest disk failure"),
        ):
            with self.assertRaisesRegex(OSError, "simulated manifest"):
                export_run_partition(self.source, self.partitions, "run-A")

        manifest_path = self.partitions / "manifest.json"
        self.assertFalse(manifest_path.exists())
        orphan = next(self.partitions.glob("wordstat-*.sqlite"))
        orphan_bytes = orphan.read_bytes()

        # The reader only follows manifest entries, so an orphan is not visible.
        with self.assertRaisesRegex(FileNotFoundError, "manifest"):
            with connect_partitioned_observations(self.partitions):
                pass

        recovered = export_run_partition(self.source, self.partitions, "run-A")
        self.assertEqual(orphan.read_bytes(), orphan_bytes)
        self.assertEqual(recovered["sha256"], hashlib.sha256(orphan_bytes).hexdigest())
        with connect_partitioned_observations(self.partitions) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0],
                2,
            )


    def test_manifest_catalog_reconciliation_is_verified_and_idempotent(self) -> None:
        export_run_partition(self.source, self.partitions, "run-A")
        registry = sqlite3.connect(":memory:")
        registry.row_factory = sqlite3.Row
        ensure_catalog_schema(registry)
        try:
            first = reconcile_partition_catalog(
                registry,
                self.partitions,
                storage_locator_for=lambda entry: (
                    "github-release://" + entry["run_id"] + "/" + entry["file"]
                ),
                verified_at="2026-12-20T07:00:00Z",
            )
            second = reconcile_partition_catalog(
                registry,
                self.partitions,
                storage_locator_for=lambda entry: (
                    "github-release://" + entry["run_id"] + "/" + entry["file"]
                ),
                verified_at="2026-12-19T07:00:00Z",
            )
            self.assertEqual(first, [("run-A", "registered")])
            self.assertEqual(second, [("run-A", "already_registered")])
            self.assertEqual(
                registry.execute("SELECT COUNT(*) FROM observation_partitions").fetchone()[0],
                1,
            )
            self.assertEqual(
                registry.execute("SELECT COUNT(*) FROM observation_index").fetchone()[0],
                2,
            )
        finally:
            registry.close()

    def test_manifest_catalog_reconciliation_rejects_corrupt_partition_before_registering(self) -> None:
        export_run_partition(self.source, self.partitions, "run-A")
        partition = next(self.partitions.glob("wordstat-*.sqlite"))
        partition.write_bytes(partition.read_bytes() + b"corruption")
        registry = sqlite3.connect(":memory:")
        ensure_catalog_schema(registry)
        try:
            with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
                reconcile_partition_catalog(
                    registry,
                    self.partitions,
                    storage_locator_for=lambda entry: "github-release://run-A",
                    verified_at="2026-12-19T07:00:00Z",
                )
            self.assertEqual(
                registry.execute("SELECT COUNT(*) FROM observation_partitions").fetchone()[0],
                0,
            )
        finally:
            registry.close()

    def test_boolean_manifest_schema_version_is_rejected(self) -> None:
        entry = export_run_partition(self.source, self.partitions, "run-A")
        manifest_path = self.partitions / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["schema_version"] = True
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        with self.assertRaisesRegex(RuntimeError, "Unsupported or invalid"):
            with connect_partitioned_observations(self.partitions):
                pass


if __name__ == "__main__":
    unittest.main()
