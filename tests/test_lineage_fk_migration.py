from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from common.database import (
    connect,
    initialize_database,
    migrate_lineage_observation_foreign_key,
)
from scripts.storage.observation_catalog import register_partition


class LineageForeignKeyMigrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "registry.sqlite"
        initialize_database(self.path)

    def tearDown(self):
        self.temp.cleanup()

    def _rebuild_legacy_lineage_fk(self, db):
        db.execute("PRAGMA foreign_keys=OFF")
        db.execute("BEGIN IMMEDIATE")
        db.execute("DROP TABLE semantic_expansion_lineage")
        db.execute("""
            CREATE TABLE semantic_expansion_lineage (
                task_id TEXT NOT NULL REFERENCES semantic_expansion_tasks(task_id),
                parent_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
                source_observation_id TEXT REFERENCES keyword_observations(observation_id),
                root_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
                depth INTEGER NOT NULL CHECK(depth >= 1),
                source_run_id TEXT REFERENCES pipeline_runs(run_id),
                created_at TEXT NOT NULL,
                PRIMARY KEY(task_id,parent_keyword_id,source_observation_id,root_keyword_id)
            )
        """)
        db.execute(
            "CREATE INDEX idx_expansion_lineage_parent "
            "ON semantic_expansion_lineage(parent_keyword_id)"
        )
        db.execute("DELETE FROM schema_migrations WHERE version=3")
        db.commit()
        db.execute("PRAGMA foreign_keys=ON")

    def _seed_domain(self, db):
        db.execute(
            "INSERT INTO pipeline_runs(run_id,stage,status,config_json) "
            "VALUES ('RUN-1','wordstat_collection','succeeded','{}')"
        )
        db.execute(
            "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
            "VALUES ('KW-1','parent','Parent','2026-01-01','2026-01-01')"
        )
        db.execute(
            "INSERT INTO semantic_expansion_tasks("
            "task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,"
            "source_collection_run_id,created_at,updated_at) "
            "VALUES ('TASK-1','KW-1','225',1,'KW-1','pending',1,'RUN-1','2026-01-01','2026-01-01')"
        )
        db.execute(
            "INSERT INTO keyword_observations("
            "observation_id,keyword_id,run_id,base_phrase,region_id,impressions,collected_at) "
            "VALUES ('OBS-1','KW-1','RUN-1','Parent','225',10,'2026-01-01')"
        )
        db.execute(
            "INSERT INTO semantic_expansion_lineage("
            "task_id,parent_keyword_id,source_observation_id,root_keyword_id,depth,source_run_id,created_at) "
            "VALUES ('TASK-1','KW-1','OBS-1','KW-1',1,'RUN-1','2026-01-01')"
        )

    def _register_compact(self, db, observation_id="OBS-1", keyword_id="KW-1", region_id="225"):
        register_partition(
            db, partition_id="PART-1", run_id="RUN-1",
            file_name="run-1.sqlite", schema_version=1, row_count=1,
            sha256="a" * 64, storage_locator="github-release://run-1",
            verified_at="2026-01-02T00:00:00Z",
            observation_records=[(observation_id, keyword_id, region_id)],
        )

    def test_fresh_database_has_compact_lineage_fk(self):
        with connect(self.path) as db:
            fk = [tuple(row) for row in db.execute(
                "PRAGMA foreign_key_list(semantic_expansion_lineage)"
            )]
            source_fk = [row for row in fk if row[3] == "source_observation_id"]
            self.assertEqual(len(source_fk), 1)
            self.assertEqual(source_fk[0][2], "observation_index")
            self.assertEqual(db.execute(
                "SELECT version FROM schema_migrations WHERE version=3"
            ).fetchone()[0], 3)

    def test_legacy_upgrade_preserves_rows_primary_key_index_and_other_fks(self):
        # Reconstruct the legacy FK target to exercise the actual upgrade path.
        with connect(self.path) as db:
            db.execute("PRAGMA foreign_keys=OFF")
            db.execute("BEGIN IMMEDIATE")
            db.execute("DROP TABLE semantic_expansion_lineage")
            db.execute("""
                CREATE TABLE semantic_expansion_lineage (
                    task_id TEXT NOT NULL REFERENCES semantic_expansion_tasks(task_id),
                    parent_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
                    source_observation_id TEXT REFERENCES keyword_observations(observation_id),
                    root_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
                    depth INTEGER NOT NULL CHECK(depth >= 1),
                    source_run_id TEXT REFERENCES pipeline_runs(run_id),
                    created_at TEXT NOT NULL,
                    PRIMARY KEY(task_id,parent_keyword_id,source_observation_id,root_keyword_id)
                )
            """)
            db.execute("CREATE INDEX idx_expansion_lineage_parent ON semantic_expansion_lineage(parent_keyword_id)")
            db.execute("DELETE FROM schema_migrations WHERE version=3")
            db.commit()
            db.execute("PRAGMA foreign_keys=ON")
            self._seed_domain(db)
            self._register_compact(db)
            db.commit()
            self.assertTrue(migrate_lineage_observation_foreign_key(db))
            row = db.execute("SELECT * FROM semantic_expansion_lineage").fetchone()
            self.assertEqual(tuple(row), ("TASK-1","KW-1","OBS-1","KW-1",1,"RUN-1","2026-01-01"))
            fk = [tuple(item) for item in db.execute("PRAGMA foreign_key_list(semantic_expansion_lineage)")]
            self.assertEqual({item[2] for item in fk},
                             {"semantic_expansion_tasks","keywords","observation_index","pipeline_runs"})
            pk = [item[1] for item in db.execute("PRAGMA table_info(semantic_expansion_lineage)") if item[5]]
            self.assertEqual(pk, ["task_id","parent_keyword_id","source_observation_id","root_keyword_id"])
            self.assertIsNotNone(db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_expansion_lineage_parent'"
            ).fetchone())
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_missing_compact_observation_fails_without_schema_version_or_data_loss(self):
        with connect(self.path) as db:
            self._rebuild_legacy_lineage_fk(db)
            self._seed_domain(db)
            db.commit()
            with self.assertRaisesRegex(RuntimeError, "absent from compact index"):
                migrate_lineage_observation_foreign_key(db)
            self.assertEqual(db.execute(
                "SELECT COUNT(*) FROM semantic_expansion_lineage"
            ).fetchone()[0], 1)
            self.assertEqual(db.execute(
                "SELECT COUNT(*) FROM keyword_observations"
            ).fetchone()[0], 1)
            self.assertIsNone(db.execute(
                "SELECT 1 FROM schema_migrations WHERE version=3"
            ).fetchone())
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_incomplete_provenance_fails_closed(self):
        with connect(self.path) as db:
            self._rebuild_legacy_lineage_fk(db)
            self._seed_domain(db)
            register_partition(
                db, partition_id="PART-1", run_id="RUN-1",
                file_name="run-1.sqlite", schema_version=1, row_count=1,
                sha256="a" * 64, storage_locator="github-release://run-1",
                verified_at="2026-01-02T00:00:00Z",
                observation_ids=["OBS-1"],
            )
            db.commit()
            with self.assertRaisesRegex(RuntimeError, "lack provenance"):
                migrate_lineage_observation_foreign_key(db)
            self.assertIsNone(db.execute(
                "SELECT 1 FROM schema_migrations WHERE version=3"
            ).fetchone())

    def test_null_lineage_source_is_preserved(self):
        with connect(self.path) as db:
            self._rebuild_legacy_lineage_fk(db)
            self._seed_domain(db)
            self._register_compact(db)
            db.commit()
            db.execute(
                "INSERT INTO semantic_expansion_lineage("
                "task_id,parent_keyword_id,source_observation_id,root_keyword_id,depth,source_run_id,created_at) "
                "VALUES ('TASK-1','KW-1',NULL,'KW-1',1,NULL,'2026-01-02')"
            )
            db.commit()
            self.assertTrue(migrate_lineage_observation_foreign_key(db))
            self.assertEqual(db.execute(
                "SELECT COUNT(*) FROM semantic_expansion_lineage WHERE source_observation_id IS NULL"
            ).fetchone()[0], 1)

    def test_failed_copy_rolls_back_table_rebuild(self):
        with connect(self.path) as db:
            db.execute("PRAGMA foreign_keys=OFF")
            db.execute("BEGIN IMMEDIATE")
            db.execute("DROP TABLE semantic_expansion_lineage")
            db.execute("""
                CREATE TABLE semantic_expansion_lineage (
                    task_id TEXT NOT NULL REFERENCES semantic_expansion_tasks(task_id),
                    parent_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
                    source_observation_id TEXT REFERENCES keyword_observations(observation_id),
                    root_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
                    depth INTEGER NOT NULL,
                    source_run_id TEXT REFERENCES pipeline_runs(run_id),
                    created_at TEXT NOT NULL,
                    PRIMARY KEY(task_id,parent_keyword_id,source_observation_id,root_keyword_id)
                )
            """)
            db.execute("CREATE INDEX idx_expansion_lineage_parent ON semantic_expansion_lineage(parent_keyword_id)")
            db.execute("DELETE FROM schema_migrations WHERE version=3")
            db.commit()
            db.execute("PRAGMA foreign_keys=ON")
            self._seed_domain(db)
            self._register_compact(db)
            db.commit()
            db.execute(
                "INSERT INTO semantic_expansion_lineage("
                "task_id,parent_keyword_id,source_observation_id,root_keyword_id,depth,source_run_id,created_at) "
                "VALUES ('TASK-1','KW-1',NULL,'KW-1',0,'RUN-1','2026-01-03')"
            )
            db.commit()
            with self.assertRaises(sqlite3.IntegrityError):
                migrate_lineage_observation_foreign_key(db)
            self.assertEqual(db.execute(
                "SELECT COUNT(*) FROM semantic_expansion_lineage"
            ).fetchone()[0], 2)
            self.assertIsNone(db.execute(
                "SELECT 1 FROM schema_migrations WHERE version=3"
            ).fetchone())
            fk = [tuple(row) for row in db.execute(
                "PRAGMA foreign_key_list(semantic_expansion_lineage)"
            )]
            source_fk = [row for row in fk if row[3] == "source_observation_id"]
            self.assertEqual(source_fk[0][2], "keyword_observations")

