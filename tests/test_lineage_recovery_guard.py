from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from common.database import connect, initialize_database
from scripts.storage.lineage_recovery_guard import verify_successful_task_lineage


class SuccessfulTaskLineageGuardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "registry.sqlite"
        initialize_database(self.path)
        with connect(self.path) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('SOURCE','wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')"
            )
            for keyword_id, query in (("PARENT", "parent"), ("CHILD", "child")):
                db.execute(
                    "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                    "VALUES (?, ?, ?, '2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                    (keyword_id, query, query),
                )
            db.execute(
                """INSERT INTO observation_partitions(
                       partition_id,run_id,file_name,schema_version,row_count,sha256,storage_locator,verified_at
                   ) VALUES ('PART-1','SOURCE','part-1.sqlite',1,1,?, 'test://part-1','2026-01-01T00:00:00Z')""",
                ("0" * 64,),
            )
            db.execute(
                """INSERT INTO observation_index(
                       observation_id,keyword_id,region_id,run_id,partition_id
                   ) VALUES ('OBS-1','CHILD','225','SOURCE','PART-1')"""
            )
            db.execute(
                """INSERT INTO keyword_observations(
                       observation_id,keyword_id,run_id,base_phrase,region_id,impressions,collected_at
                   ) VALUES ('OBS-1','CHILD','SOURCE','child','225',10,'2026-01-01T00:00:00Z')"""
            )
            db.execute(
                """INSERT INTO semantic_expansion_tasks(
                       task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,
                       source_collection_run_id,created_at,updated_at
                   ) VALUES ('TASK-1','CHILD','225',1,'PARENT','collected',1,'SOURCE',
                             '2026-01-02T00:00:00Z','2026-01-02T00:00:00Z')"""
            )
            db.execute(
                """INSERT INTO semantic_expansion_lineage(
                       task_id,parent_keyword_id,source_observation_id,root_keyword_id,
                       depth,source_run_id,created_at
                   ) VALUES ('TASK-1','PARENT','OBS-1','PARENT',1,'SOURCE','2026-01-02T00:00:00Z')"""
            )
        self.events = [
            {
                "event_type": "tasks_enqueued",
                "payload": {
                    "region_id": "225",
                    "tasks": [{
                        "task_id": "TASK-1",
                        "keyword_id": "CHILD",
                        "lineage": [{
                            "parent_keyword_id": "PARENT",
                            "source_observation_id": "OBS-1",
                            "root_keyword_id": "PARENT",
                            "depth": 1,
                            "source_run_id": "SOURCE",
                            "created_at": "2026-01-02T00:00:00Z",
                        }],
                    }],
                },
            },
            {
                "event_type": "task_outcome_recorded",
                "payload": {"task_id": "TASK-1", "outcome": "collected"},
            },
        ]

    def tearDown(self):
        self.temp.cleanup()

    def test_exact_lineage_and_foreign_key_are_verified(self):
        result = verify_successful_task_lineage(self.path, self.events)
        self.assertEqual(result, {
            "status": "verified", "successful_tasks": 1, "lineage_rows": 1,
        })

    def test_multiple_enqueue_events_accumulate_lineage_links(self):
        with connect(self.path) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('SOURCE-2','wordstat_collection','succeeded','2026-01-03T00:00:00Z','{}')"
            )
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('PARENT-2','parent-2','parent-2','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                """INSERT INTO observation_partitions(
                       partition_id,run_id,file_name,schema_version,row_count,sha256,storage_locator,verified_at
                   ) VALUES ('PART-2','SOURCE-2','part-2.sqlite',1,1,?, 'test://part-2','2026-01-03T00:00:00Z')""",
                ("1" * 64,),
            )
            db.execute(
                """INSERT INTO observation_index(
                       observation_id,keyword_id,region_id,run_id,partition_id
                   ) VALUES ('OBS-2','CHILD','225','SOURCE-2','PART-2')"""
            )
            db.execute(
                """INSERT INTO keyword_observations(
                       observation_id,keyword_id,run_id,base_phrase,region_id,impressions,collected_at
                   ) VALUES ('OBS-2','CHILD','SOURCE-2','child','225',11,'2026-01-03T00:00:00Z')"""
            )
            db.execute(
                """INSERT INTO semantic_expansion_lineage(
                       task_id,parent_keyword_id,source_observation_id,root_keyword_id,
                       depth,source_run_id,created_at
                   ) VALUES ('TASK-1','PARENT-2','OBS-2','PARENT-2',1,'SOURCE-2','2026-01-03T00:00:00Z')"""
            )
        second_enqueue = {
            "event_type": "tasks_enqueued",
            "payload": {
                "region_id": "225",
                "tasks": [{
                    "task_id": "TASK-1",
                    "keyword_id": "CHILD",
                    "lineage": [
                        self.events[0]["payload"]["tasks"][0]["lineage"][0],
                        {
                            "parent_keyword_id": "PARENT-2",
                            "source_observation_id": "OBS-2",
                            "root_keyword_id": "PARENT-2",
                            "depth": 1,
                            "source_run_id": "SOURCE-2",
                            "created_at": "2026-01-03T00:00:00Z",
                        },
                    ],
                }],
            },
        }
        result = verify_successful_task_lineage(
            self.path, [self.events[0], second_enqueue, self.events[1]]
        )
        self.assertEqual(result, {
            "status": "verified", "successful_tasks": 1, "lineage_rows": 2,
        })

    def test_missing_lineage_row_blocks_success_after_cursor_advanced(self):
        with connect(self.path) as db:
            db.execute("DELETE FROM semantic_expansion_lineage WHERE task_id='TASK-1'")
        with self.assertRaisesRegex(RuntimeError, "differs from durable enqueue journal"):
            verify_successful_task_lineage(self.path, self.events)

    def test_dangling_source_observation_blocks_success(self):
        with connect(self.path) as db:
            db.execute("PRAGMA foreign_keys=OFF")
            db.execute("DELETE FROM keyword_observations WHERE observation_id='OBS-1'")
            db.execute("PRAGMA foreign_keys=ON")
        with self.assertRaisesRegex(RuntimeError, "source provenance"):
            verify_successful_task_lineage(self.path, self.events)

    def test_conflicting_lineage_values_block_success(self):
        with connect(self.path) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('OTHER','wordstat_collection','succeeded','2026-01-04T00:00:00Z','{}')"
            )
            db.execute(
                "UPDATE semantic_expansion_lineage SET source_run_id='OTHER' WHERE task_id='TASK-1'"
            )
        with self.assertRaisesRegex(RuntimeError, "differs from durable enqueue journal"):
            verify_successful_task_lineage(self.path, self.events)


if __name__ == "__main__":
    unittest.main()
