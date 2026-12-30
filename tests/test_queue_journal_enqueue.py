from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from common.database import connect, initialize_database
from scripts.storage.queue_journal_enqueue import apply_task_enqueue_event
from scripts.storage.observation_catalog import ensure_catalog_schema, register_partition


class QueueJournalEnqueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp.name) / "registry.sqlite"
        initialize_database(self.db_path)
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('SOURCE','wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')"
            )
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-CHILD','child','Child phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO keyword_observations(observation_id,keyword_id,run_id,base_phrase,region_id,impressions,collected_at) "
                "VALUES ('OBS-1','KW-CHILD','SOURCE','Parent phrase','225',123,'2026-01-01T00:00:00Z')"
            )

    def tearDown(self):
        self.temp.cleanup()

    def event(self, tasks, keywords=None, event_type="tasks_enqueued"):
        return {
            "event_type": event_type,
            "recorded_at": "2026-01-02T00:00:00Z",
            "precondition": {"region_id": "225"},
            "payload": {
                "region_id": "225",
                "task_ids": [item["task_id"] for item in tasks],
                "keywords": keywords or [],
                "tasks": tasks,
            },
        }

    def task(self, task_id="EXP-1", create_task=True):
        return {
            "task_id": task_id,
            "keyword_id": "KW-CHILD",
            "region_id": "225",
            "depth": 1,
            "root_keyword_id": "KW-PARENT",
            "status": "pending" if create_task else None,
            "priority": 123 if create_task else None,
            "max_impressions": 123 if create_task else None,
            "source_collection_run_id": "SOURCE" if create_task else None,
            "created_at": "2026-01-02T00:00:00Z" if create_task else None,
            "updated_at": "2026-01-02T00:00:00Z" if create_task else None,
            "create_task": create_task,
            "lineage": [{
                "parent_keyword_id": "KW-PARENT",
                "source_observation_id": "OBS-1",
                "root_keyword_id": "KW-PARENT",
                "depth": 1,
                "source_run_id": "SOURCE",
                "created_at": "2026-01-02T00:00:00Z",
            }],
        }

    def register_valid_source(self, db):
        register_partition(
            db, partition_id="partition-source", run_id="SOURCE",
            file_name="source.sqlite", schema_version=1, row_count=1,
            sha256="a" * 64, storage_locator="github-release://source",
            verified_at="2026-01-01T00:00:00Z",
            observation_records=[("OBS-1", "KW-CHILD", "225")],
        )

    def test_event_creates_task_and_lineage(self):
        parent = {
            "keyword_id": "KW-PARENT",
            "normalized_query": "parent",
            "display_query": "Parent phrase",
            "first_seen_at": "2026-01-02T00:00:00Z",
            "created_at": "2026-01-02T00:00:00Z",
        }
        event = self.event([self.task()], [parent])
        with connect(self.db_path) as db:
            self.register_valid_source(db)
            apply_task_enqueue_event(db, event)
        with connect(self.db_path) as db:
            task = db.execute(
                "SELECT task_id,status,depth FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
            lineage = db.execute(
                "SELECT COUNT(*) FROM semantic_expansion_lineage WHERE task_id='EXP-1'"
            ).fetchone()[0]
        self.assertEqual(tuple(task), ("EXP-1", "pending", 1))
        self.assertEqual(lineage, 1)

    def test_lineage_only_event_requires_existing_task(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','pending',123,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            self.register_valid_source(db)
            apply_task_enqueue_event(db, self.event([self.task(create_task=False)]))
        with connect(self.db_path) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM semantic_expansion_lineage WHERE task_id='EXP-1'").fetchone()[0],
                1,
            )

    def test_lineage_replay_monotonically_refreshes_pending_task_priority(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,max_impressions,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','pending',123,123,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            self.register_valid_source(db)
            item = self.task(create_task=False)
            item["task_update"] = {"priority": 700, "max_impressions": 700}
            apply_task_enqueue_event(db, self.event([item]))
        with connect(self.db_path) as db:
            row = db.execute(
                "SELECT priority,max_impressions,status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
        self.assertEqual(tuple(row), (700, 700, "pending"))

    def test_lineage_event_can_reconstruct_missing_legacy_task_snapshot(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','collected',123,'SOURCE','2026-01-01T00:00:00Z','2026-01-02T00:00:00Z')"
            )
            self.register_valid_source(db)
            db.execute("DELETE FROM semantic_expansion_tasks WHERE task_id='EXP-1'")
        item = self.task(create_task=False)
        item["task_snapshot"] = {
            "task_id": "EXP-1", "keyword_id": "KW-CHILD", "region_id": "225",
            "depth": 1, "root_keyword_id": "KW-PARENT", "status": "collected",
            "priority": 123, "max_impressions": 123, "source_collection_run_id": "SOURCE",
            "attempts": 2, "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-02T00:00:00Z", "last_error": None,
        }
        with connect(self.db_path) as db:
            apply_task_enqueue_event(db, self.event([item]))
        with connect(self.db_path) as db:
            row = db.execute(
                "SELECT status,attempts FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
        self.assertEqual(tuple(row), ("collected", 2))

    def test_replay_uses_compact_provenance_after_payload_table_retirement(self):
        with connect(self.db_path) as db:
            db.execute("PRAGMA foreign_keys = OFF")
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from common.database import connect, initialize_database
from scripts.storage.queue_journal_enqueue import apply_task_enqueue_event
from scripts.storage.observation_catalog import ensure_catalog_schema, register_partition


class QueueJournalEnqueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp.name) / "registry.sqlite"
        initialize_database(self.db_path)
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('SOURCE','wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')"
            )
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-CHILD','child','Child phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO keyword_observations(observation_id,keyword_id,run_id,base_phrase,region_id,impressions,collected_at) "
                "VALUES ('OBS-1','KW-CHILD','SOURCE','Parent phrase','225',123,'2026-01-01T00:00:00Z')"
            )

    def tearDown(self):
        self.temp.cleanup()

    def event(self, tasks, keywords=None, event_type="tasks_enqueued"):
        return {
            "event_type": event_type,
            "recorded_at": "2026-01-02T00:00:00Z",
            "precondition": {"region_id": "225"},
            "payload": {
                "region_id": "225",
                "task_ids": [item["task_id"] for item in tasks],
                "keywords": keywords or [],
                "tasks": tasks,
            },
        }

    def task(self, task_id="EXP-1", create_task=True):
        return {
            "task_id": task_id,
            "keyword_id": "KW-CHILD",
            "region_id": "225",
            "depth": 1,
            "root_keyword_id": "KW-PARENT",
            "status": "pending" if create_task else None,
            "priority": 123 if create_task else None,
            "max_impressions": 123 if create_task else None,
            "source_collection_run_id": "SOURCE" if create_task else None,
            "created_at": "2026-01-02T00:00:00Z" if create_task else None,
            "updated_at": "2026-01-02T00:00:00Z" if create_task else None,
            "create_task": create_task,
            "lineage": [{
                "parent_keyword_id": "KW-PARENT",
                "source_observation_id": "OBS-1",
                "root_keyword_id": "KW-PARENT",
                "depth": 1,
                "source_run_id": "SOURCE",
                "created_at": "2026-01-02T00:00:00Z",
            }],
        }

    def register_valid_source(self, db):
        register_partition(
            db, partition_id="partition-source", run_id="SOURCE",
            file_name="source.sqlite", schema_version=1, row_count=1,
            sha256="a" * 64, storage_locator="github-release://source",
            verified_at="2026-01-01T00:00:00Z",
            observation_records=[("OBS-1", "KW-CHILD", "225")],
        )

    def test_event_creates_task_and_lineage(self):
        parent = {
            "keyword_id": "KW-PARENT",
            "normalized_query": "parent",
            "display_query": "Parent phrase",
            "first_seen_at": "2026-01-02T00:00:00Z",
            "created_at": "2026-01-02T00:00:00Z",
        }
        event = self.event([self.task()], [parent])
        with connect(self.db_path) as db:
            self.register_valid_source(db)
            apply_task_enqueue_event(db, event)
        with connect(self.db_path) as db:
            task = db.execute(
                "SELECT task_id,status,depth FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
            lineage = db.execute(
                "SELECT COUNT(*) FROM semantic_expansion_lineage WHERE task_id='EXP-1'"
            ).fetchone()[0]
        self.assertEqual(tuple(task), ("EXP-1", "pending", 1))
        self.assertEqual(lineage, 1)

    def test_lineage_only_event_requires_existing_task(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','pending',123,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            self.register_valid_source(db)
            apply_task_enqueue_event(db, self.event([self.task(create_task=False)]))
        with connect(self.db_path) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM semantic_expansion_lineage WHERE task_id='EXP-1'").fetchone()[0],
                1,
            )

    def test_lineage_replay_monotonically_refreshes_pending_task_priority(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,max_impressions,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','pending',123,123,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            self.register_valid_source(db)
            item = self.task(create_task=False)
            item["task_update"] = {"priority": 700, "max_impressions": 700}
            apply_task_enqueue_event(db, self.event([item]))
        with connect(self.db_path) as db:
            row = db.execute(
                "SELECT priority,max_impressions,status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
        self.assertEqual(tuple(row), (700, 700, "pending"))

    def test_lineage_event_can_reconstruct_missing_legacy_task_snapshot(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','collected',123,'SOURCE','2026-01-01T00:00:00Z','2026-01-02T00:00:00Z')"
            )
            self.register_valid_source(db)
            db.execute("DELETE FROM semantic_expansion_tasks WHERE task_id='EXP-1'")
        item = self.task(create_task=False)
        item["task_snapshot"] = {
            "task_id": "EXP-1", "keyword_id": "KW-CHILD", "region_id": "225",
            "depth": 1, "root_keyword_id": "KW-PARENT", "status": "collected",
            "priority": 123, "max_impressions": 123, "source_collection_run_id": "SOURCE",
            "attempts": 2, "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-02T00:00:00Z", "last_error": None,
        }
        with connect(self.db_path) as db:
            apply_task_enqueue_event(db, self.event([item]))
        with connect(self.db_path) as db:
            row = db.execute(
                "SELECT status,attempts FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
        self.assertEqual(tuple(row), ("collected", 2))

    def test_replay_uses_compact_provenance_after_payload_table_retirement(self):
        with connect(self.db_path) as db:
            db.execute("PRAGMA foreign_keys = OFF")
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-WRONG','wrong','Wrong','2026-01-01','2026-01-01')"
            )
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from common.database import connect, initialize_database
from scripts.storage.queue_journal_enqueue import apply_task_enqueue_event
from scripts.storage.observation_catalog import ensure_catalog_schema, register_partition


class QueueJournalEnqueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp.name) / "registry.sqlite"
        initialize_database(self.db_path)
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('SOURCE','wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')"
            )
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-CHILD','child','Child phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO keyword_observations(observation_id,keyword_id,run_id,base_phrase,region_id,impressions,collected_at) "
                "VALUES ('OBS-1','KW-CHILD','SOURCE','Parent phrase','225',123,'2026-01-01T00:00:00Z')"
            )

    def tearDown(self):
        self.temp.cleanup()

    def event(self, tasks, keywords=None, event_type="tasks_enqueued"):
        return {
            "event_type": event_type,
            "recorded_at": "2026-01-02T00:00:00Z",
            "precondition": {"region_id": "225"},
            "payload": {
                "region_id": "225",
                "task_ids": [item["task_id"] for item in tasks],
                "keywords": keywords or [],
                "tasks": tasks,
            },
        }

    def task(self, task_id="EXP-1", create_task=True):
        return {
            "task_id": task_id,
            "keyword_id": "KW-CHILD",
            "region_id": "225",
            "depth": 1,
            "root_keyword_id": "KW-PARENT",
            "status": "pending" if create_task else None,
            "priority": 123 if create_task else None,
            "max_impressions": 123 if create_task else None,
            "source_collection_run_id": "SOURCE" if create_task else None,
            "created_at": "2026-01-02T00:00:00Z" if create_task else None,
            "updated_at": "2026-01-02T00:00:00Z" if create_task else None,
            "create_task": create_task,
            "lineage": [{
                "parent_keyword_id": "KW-PARENT",
                "source_observation_id": "OBS-1",
                "root_keyword_id": "KW-PARENT",
                "depth": 1,
                "source_run_id": "SOURCE",
                "created_at": "2026-01-02T00:00:00Z",
            }],
        }

    def register_valid_source(self, db):
        register_partition(
            db, partition_id="partition-source", run_id="SOURCE",
            file_name="source.sqlite", schema_version=1, row_count=1,
            sha256="a" * 64, storage_locator="github-release://source",
            verified_at="2026-01-01T00:00:00Z",
            observation_records=[("OBS-1", "KW-CHILD", "225")],
        )

    def test_event_creates_task_and_lineage(self):
        parent = {
            "keyword_id": "KW-PARENT",
            "normalized_query": "parent",
            "display_query": "Parent phrase",
            "first_seen_at": "2026-01-02T00:00:00Z",
            "created_at": "2026-01-02T00:00:00Z",
        }
        event = self.event([self.task()], [parent])
        with connect(self.db_path) as db:
            self.register_valid_source(db)
            apply_task_enqueue_event(db, event)
        with connect(self.db_path) as db:
            task = db.execute(
                "SELECT task_id,status,depth FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
            lineage = db.execute(
                "SELECT COUNT(*) FROM semantic_expansion_lineage WHERE task_id='EXP-1'"
            ).fetchone()[0]
        self.assertEqual(tuple(task), ("EXP-1", "pending", 1))
        self.assertEqual(lineage, 1)

    def test_lineage_only_event_requires_existing_task(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','pending',123,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            self.register_valid_source(db)
            apply_task_enqueue_event(db, self.event([self.task(create_task=False)]))
        with connect(self.db_path) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM semantic_expansion_lineage WHERE task_id='EXP-1'").fetchone()[0],
                1,
            )

    def test_lineage_replay_monotonically_refreshes_pending_task_priority(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,max_impressions,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','pending',123,123,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            self.register_valid_source(db)
            item = self.task(create_task=False)
            item["task_update"] = {"priority": 700, "max_impressions": 700}
            apply_task_enqueue_event(db, self.event([item]))
        with connect(self.db_path) as db:
            row = db.execute(
                "SELECT priority,max_impressions,status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
        self.assertEqual(tuple(row), (700, 700, "pending"))

    def test_lineage_event_can_reconstruct_missing_legacy_task_snapshot(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','collected',123,'SOURCE','2026-01-01T00:00:00Z','2026-01-02T00:00:00Z')"
            )
            self.register_valid_source(db)
            db.execute("DELETE FROM semantic_expansion_tasks WHERE task_id='EXP-1'")
        item = self.task(create_task=False)
        item["task_snapshot"] = {
            "task_id": "EXP-1", "keyword_id": "KW-CHILD", "region_id": "225",
            "depth": 1, "root_keyword_id": "KW-PARENT", "status": "collected",
            "priority": 123, "max_impressions": 123, "source_collection_run_id": "SOURCE",
            "attempts": 2, "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-02T00:00:00Z", "last_error": None,
        }
        with connect(self.db_path) as db:
            apply_task_enqueue_event(db, self.event([item]))
        with connect(self.db_path) as db:
            row = db.execute(
                "SELECT status,attempts FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
        self.assertEqual(tuple(row), ("collected", 2))

    def test_replay_uses_compact_provenance_after_payload_table_retirement(self):
        with connect(self.db_path) as db:
            db.execute("PRAGMA foreign_keys = OFF")
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from common.database import connect, initialize_database
from scripts.storage.queue_journal_enqueue import apply_task_enqueue_event
from scripts.storage.observation_catalog import ensure_catalog_schema, register_partition


class QueueJournalEnqueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp.name) / "registry.sqlite"
        initialize_database(self.db_path)
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                "VALUES ('SOURCE','wordstat_collection','succeeded','2026-01-01T00:00:00Z','{}')"
            )
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-CHILD','child','Child phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO keyword_observations(observation_id,keyword_id,run_id,base_phrase,region_id,impressions,collected_at) "
                "VALUES ('OBS-1','KW-CHILD','SOURCE','Parent phrase','225',123,'2026-01-01T00:00:00Z')"
            )

    def tearDown(self):
        self.temp.cleanup()

    def event(self, tasks, keywords=None, event_type="tasks_enqueued"):
        return {
            "event_type": event_type,
            "recorded_at": "2026-01-02T00:00:00Z",
            "precondition": {"region_id": "225"},
            "payload": {
                "region_id": "225",
                "task_ids": [item["task_id"] for item in tasks],
                "keywords": keywords or [],
                "tasks": tasks,
            },
        }

    def task(self, task_id="EXP-1", create_task=True):
        return {
            "task_id": task_id,
            "keyword_id": "KW-CHILD",
            "region_id": "225",
            "depth": 1,
            "root_keyword_id": "KW-PARENT",
            "status": "pending" if create_task else None,
            "priority": 123 if create_task else None,
            "max_impressions": 123 if create_task else None,
            "source_collection_run_id": "SOURCE" if create_task else None,
            "created_at": "2026-01-02T00:00:00Z" if create_task else None,
            "updated_at": "2026-01-02T00:00:00Z" if create_task else None,
            "create_task": create_task,
            "lineage": [{
                "parent_keyword_id": "KW-PARENT",
                "source_observation_id": "OBS-1",
                "root_keyword_id": "KW-PARENT",
                "depth": 1,
                "source_run_id": "SOURCE",
                "created_at": "2026-01-02T00:00:00Z",
            }],
        }

    def register_valid_source(self, db):
        register_partition(
            db, partition_id="partition-source", run_id="SOURCE",
            file_name="source.sqlite", schema_version=1, row_count=1,
            sha256="a" * 64, storage_locator="github-release://source",
            verified_at="2026-01-01T00:00:00Z",
            observation_records=[("OBS-1", "KW-CHILD", "225")],
        )

    def test_event_creates_task_and_lineage(self):
        parent = {
            "keyword_id": "KW-PARENT",
            "normalized_query": "parent",
            "display_query": "Parent phrase",
            "first_seen_at": "2026-01-02T00:00:00Z",
            "created_at": "2026-01-02T00:00:00Z",
        }
        event = self.event([self.task()], [parent])
        with connect(self.db_path) as db:
            self.register_valid_source(db)
            apply_task_enqueue_event(db, event)
        with connect(self.db_path) as db:
            task = db.execute(
                "SELECT task_id,status,depth FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
            lineage = db.execute(
                "SELECT COUNT(*) FROM semantic_expansion_lineage WHERE task_id='EXP-1'"
            ).fetchone()[0]
        self.assertEqual(tuple(task), ("EXP-1", "pending", 1))
        self.assertEqual(lineage, 1)

    def test_lineage_only_event_requires_existing_task(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','pending',123,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            self.register_valid_source(db)
            apply_task_enqueue_event(db, self.event([self.task(create_task=False)]))
        with connect(self.db_path) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM semantic_expansion_lineage WHERE task_id='EXP-1'").fetchone()[0],
                1,
            )

    def test_lineage_replay_monotonically_refreshes_pending_task_priority(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,max_impressions,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','pending',123,123,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            self.register_valid_source(db)
            item = self.task(create_task=False)
            item["task_update"] = {"priority": 700, "max_impressions": 700}
            apply_task_enqueue_event(db, self.event([item]))
        with connect(self.db_path) as db:
            row = db.execute(
                "SELECT priority,max_impressions,status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
        self.assertEqual(tuple(row), (700, 700, "pending"))

    def test_lineage_event_can_reconstruct_missing_legacy_task_snapshot(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',1,'KW-PARENT','collected',123,'SOURCE','2026-01-01T00:00:00Z','2026-01-02T00:00:00Z')"
            )
            self.register_valid_source(db)
            db.execute("DELETE FROM semantic_expansion_tasks WHERE task_id='EXP-1'")
        item = self.task(create_task=False)
        item["task_snapshot"] = {
            "task_id": "EXP-1", "keyword_id": "KW-CHILD", "region_id": "225",
            "depth": 1, "root_keyword_id": "KW-PARENT", "status": "collected",
            "priority": 123, "max_impressions": 123, "source_collection_run_id": "SOURCE",
            "attempts": 2, "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-02T00:00:00Z", "last_error": None,
        }
        with connect(self.db_path) as db:
            apply_task_enqueue_event(db, self.event([item]))
        with connect(self.db_path) as db:
            row = db.execute(
                "SELECT status,attempts FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
            ).fetchone()
        self.assertEqual(tuple(row), ("collected", 2))

    def test_replay_uses_compact_provenance_after_payload_table_retirement(self):
        with connect(self.db_path) as db:
            db.execute("PRAGMA foreign_keys = OFF")
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-WRONG','wrong','Wrong','2026-01-01','2026-01-01')"
            )
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-WRONG','wrong','Wrong','2026-01-01','2026-01-01')"
            )
            ensure_catalog_schema(db)
            register_partition(
                db, partition_id="partition-source", run_id="SOURCE",
                file_name="source.sqlite", schema_version=1, row_count=1,
                sha256="a" * 64, storage_locator="github-release://source",
                verified_at="2026-01-01T00:00:00Z",
                observation_records=[("OBS-1", "KW-CHILD", "225")],
            )
            db.execute("DROP TABLE keyword_observations")
            db.execute("PRAGMA foreign_keys = ON")
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            apply_task_enqueue_event(db, self.event([self.task()]))

        with connect(self.db_path) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM semantic_expansion_lineage WHERE source_observation_id='OBS-1'").fetchone()[0],
                1,
            )

    def test_replay_rejects_disagreement_between_legacy_and_compact_provenance(self):
        with connect(self.db_path) as db:
            db.execute("PRAGMA foreign_keys = OFF")
            ensure_catalog_schema(db)
            register_partition(
                db, partition_id="partition-source", run_id="SOURCE",
                file_name="source.sqlite", schema_version=1, row_count=1,
                sha256="a" * 64, storage_locator="github-release://source",
                verified_at="2026-01-01T00:00:00Z",
                observation_records=[("OBS-1", "KW-WRONG", "225")],
            )
            db.execute("PRAGMA foreign_keys = ON")
            with self.assertRaisesRegex(ValueError, "compact provenance"):
                apply_task_enqueue_event(db, self.event([self.task()]))

    def test_replay_rejects_compact_index_without_registered_partition(self):
        with connect(self.db_path) as db:
            db.execute("PRAGMA foreign_keys = OFF")
            ensure_catalog_schema(db)
            db.execute(
                "INSERT INTO observation_index(observation_id,keyword_id,region_id,run_id,partition_id) "
                "VALUES ('OBS-1','KW-CHILD','225','SOURCE','MISSING-PARTITION')"
            )
            db.execute("PRAGMA foreign_keys = ON")
            with self.assertRaisesRegex(ValueError, "legacy and compact provenance disagree|compact provenance"):
                apply_task_enqueue_event(db, self.event([self.task()]))
            db.execute("DELETE FROM observation_index WHERE partition_id='MISSING-PARTITION'")

    def test_compact_provenance_mismatch_fails_closed_without_payload_table(self):
        with connect(self.db_path) as db:
            db.execute("PRAGMA foreign_keys = OFF")
            ensure_catalog_schema(db)
            register_partition(
                db, partition_id="partition-source", run_id="SOURCE",
                file_name="source.sqlite", schema_version=1, row_count=1,
                sha256="a" * 64, storage_locator="github-release://source",
                verified_at="2026-01-01T00:00:00Z",
                observation_records=[("OBS-1", "KW-WRONG", "225")],
            )
            db.execute("DROP TABLE keyword_observations")
            db.execute("PRAGMA foreign_keys = ON")
            with self.assertRaisesRegex(ValueError, "provenance"):
                apply_task_enqueue_event(db, self.event([self.task()]))

    def test_conflicting_existing_task_fails_closed(self):
        with connect(self.db_path) as db:
            db.execute(
                "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                "VALUES ('KW-PARENT','parent','Parent phrase','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            db.execute(
                "INSERT INTO semantic_expansion_tasks(task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,source_collection_run_id,created_at,updated_at) "
                "VALUES ('EXP-1','KW-CHILD','225',2,'KW-PARENT','pending',123,'SOURCE','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
            )
            with self.assertRaisesRegex(ValueError, "conflicts"):
                apply_task_enqueue_event(db, self.event([self.task()]))


if __name__ == "__main__":
    unittest.main()
