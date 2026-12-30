from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from common.database import connect, initialize_database
from scripts.collectors.semantic_expansion_worker import process_pending_tasks


class LegacySemanticExpansionWorkerDisabledTests(unittest.TestCase):
    def test_legacy_entry_point_fails_closed_without_mutating_queue(self):
        with tempfile.TemporaryDirectory() as temporary:
            db_path = Path(temporary) / "registry.sqlite"
            initialize_database(db_path)
            with connect(db_path) as db:
                db.execute(
                    "INSERT INTO pipeline_runs(run_id,stage,status,started_at,config_json) "
                    "VALUES ('SOURCE','wordstat_collection','succeeded',"
                    "'2026-01-01T00:00:00Z','{}')"
                )
                db.execute(
                    "INSERT INTO keywords(keyword_id,normalized_query,display_query,first_seen_at,created_at) "
                    "VALUES ('KW-1','query','query','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
                )
                db.execute(
                    "INSERT INTO semantic_expansion_tasks("
                    "task_id,keyword_id,region_id,depth,root_keyword_id,status,priority,"
                    "source_collection_run_id,created_at,updated_at"
                    ") VALUES ('EXP-1','KW-1','225',1,'KW-1','pending',1,'SOURCE',"
                    "'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')"
                )

            collector_calls = []
            with self.assertRaisesRegex(RuntimeError, "direct task-status updates bypass"):
                process_pending_tasks(
                    db_path,
                    "225",
                    "SOURCE",
                    collector=lambda *args: collector_calls.append(args),
                )

            self.assertEqual(collector_calls, [])
            with connect(db_path) as db:
                row = db.execute(
                    "SELECT status FROM semantic_expansion_tasks WHERE task_id='EXP-1'"
                ).fetchone()
                self.assertEqual(row["status"], "pending")
                self.assertEqual(
                    db.execute("SELECT COUNT(*) FROM pipeline_runs").fetchone()[0],
                    1,
                )


if __name__ == "__main__":
    unittest.main()
