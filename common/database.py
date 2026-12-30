"""SQLite connection and schema initialization."""
from __future__ import annotations

import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from common.config import DEFAULT_DB_PATH
from scripts.storage.observation_catalog import (\n    ensure_catalog_schema, verify_lineage_observation_index,\n)

SCHEMA_PATH = Path(__file__).resolve().parents[1] / "docs" / "schema.sql"

_LINEAGE_TABLE_SQL = """
CREATE TABLE semantic_expansion_lineage_v3 (
    task_id TEXT NOT NULL REFERENCES semantic_expansion_tasks(task_id),
    parent_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
    source_observation_id TEXT REFERENCES observation_index(observation_id),
    root_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
    depth INTEGER NOT NULL CHECK (depth >= 1),
    source_run_id TEXT REFERENCES pipeline_runs(run_id),
    created_at TEXT NOT NULL,
    PRIMARY KEY(task_id, parent_keyword_id, source_observation_id, root_keyword_id)
)
"""


@contextmanager
def connect(db_path: str | Path = DEFAULT_DB_PATH):
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA journal_mode = WAL")
        with connection:
            yield connection


def migrate_lineage_observation_foreign_key(connection: sqlite3.Connection) -> bool:
    """Move lineage's observation FK to the verified compact identity index.

    This migration deliberately refuses to infer or backfill catalog rows from
    the legacy payload table. The caller must first register every partition
    from independently verified partition files. The legacy payload table is
    retained; only the FK target changes.
    """
    if connection.in_transaction:
        raise RuntimeError(
            "Lineage FK migration requires a connection with no active transaction"
        )

    migrations = {
        row[0] for row in connection.execute(
            "SELECT version FROM schema_migrations"
        )
    }
    if 3 in migrations:
        return False

    # A legacy database may have no catalog yet. Creating the empty catalog is
    # safe, but non-empty lineage will then fail the strict preflight below.
    ensure_catalog_schema(connection)

    violations = connection.execute("PRAGMA foreign_key_check").fetchall()
    if violations:
        raise RuntimeError(
            f"Cannot migrate lineage FK: existing foreign-key violations: {len(violations)}"
        )

    incomplete = connection.execute(
        """SELECT COUNT(*) FROM observation_index
           WHERE keyword_id IS NULL OR trim(keyword_id)=''
              OR region_id IS NULL OR trim(region_id)=''
              OR run_id IS NULL OR trim(run_id)=''
              OR partition_id IS NULL OR trim(partition_id)=''"""
    ).fetchone()[0]
    if incomplete:
        raise RuntimeError(
            f"Cannot migrate lineage FK: {incomplete} compact observation rows lack provenance"
        )

    # Validate that every catalog row belongs to a registered partition and
    # that partition row counts agree with the compact index.
    bad_partitions = connection.execute(
        """SELECT COUNT(*) FROM observation_partitions p
           WHERE p.row_count != (
               SELECT COUNT(*) FROM observation_index i
               WHERE i.partition_id=p.partition_id AND i.run_id=p.run_id
           )"""
    ).fetchone()[0]
    orphan_index = connection.execute(
        """SELECT COUNT(*) FROM observation_index i
           LEFT JOIN observation_partitions p
             ON p.partition_id=i.partition_id AND p.run_id=i.run_id
           WHERE p.partition_id IS NULL"""
    ).fetchone()[0]
    if bad_partitions or orphan_index:
        raise RuntimeError(
            "Cannot migrate lineage FK: compact catalog partition inventory is incomplete"
        )

    missing_lineage = connection.execute(
        """SELECT COUNT(*) FROM semantic_expansion_lineage l
           LEFT JOIN observation_index i
             ON i.observation_id=l.source_observation_id
           WHERE l.source_observation_id IS NOT NULL
             AND i.observation_id IS NULL"""
    ).fetchone()[0]
    if missing_lineage:
        raise RuntimeError(
            f"Cannot migrate lineage FK: {missing_lineage} lineage observations are absent from compact index"
        )

    mismatched_lineage = connection.execute(
        """SELECT COUNT(*) FROM semantic_expansion_lineage l
           JOIN observation_index i
             ON i.observation_id=l.source_observation_id
           WHERE l.source_run_id IS NOT NULL AND l.source_run_id != i.run_id"""
    ).fetchone()[0]
    if mismatched_lineage:
        raise RuntimeError(
            f"Cannot migrate lineage FK: {mismatched_lineage} source run IDs disagree with compact index"
        )

    # The FK alone checks identity existence. This additional gate verifies
    # semantic lineage provenance against parent keyword and task region too.
    verify_lineage_observation_index(connection)

    # SQLite cannot change foreign_keys inside a transaction. Disable it only
    # around this controlled table rebuild, then run a full FK check before
    # committing and always restore enforcement.
    was_enabled = connection.execute("PRAGMA foreign_keys").fetchone()[0]
    if was_enabled:
        connection.execute("PRAGMA foreign_keys = OFF")
    try:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(_LINEAGE_TABLE_SQL)
        connection.execute(
            """INSERT INTO semantic_expansion_lineage_v3(
                   task_id, parent_keyword_id, source_observation_id,
                   root_keyword_id, depth, source_run_id, created_at
               )
               SELECT task_id, parent_keyword_id, source_observation_id,
                      root_keyword_id, depth, source_run_id, created_at
               FROM semantic_expansion_lineage"""
        )
        connection.execute("DROP TABLE semantic_expansion_lineage")
        connection.execute(
            "ALTER TABLE semantic_expansion_lineage_v3 RENAME TO semantic_expansion_lineage"
        )
        connection.execute(
            "CREATE INDEX idx_expansion_lineage_parent "
            "ON semantic_expansion_lineage(parent_keyword_id)"
        )
        remaining = connection.execute("PRAGMA foreign_key_check").fetchall()
        if remaining:
            raise RuntimeError(
                f"Lineage FK migration produced {len(remaining)} foreign-key violations"
            )
        connection.execute(
            """INSERT INTO schema_migrations(version, applied_at)
               VALUES (3, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))"""
        )
        connection.commit()
    except Exception:
        if connection.in_transaction:
            connection.rollback()
        raise
    finally:
        if was_enabled:
            connection.execute("PRAGMA foreign_keys = ON")

    return True


def initialize_database(
    db_path: str | Path = DEFAULT_DB_PATH,
    schema_path: str | Path = SCHEMA_PATH,
) -> None:
    schema_file = Path(schema_path)
    if not schema_file.exists():
        raise FileNotFoundError(f"SQLite schema not found: {schema_file}")
    with connect(db_path) as connection:
        connection.executescript(schema_file.read_text(encoding="utf-8"))
        connection.execute(
            """
            INSERT OR IGNORE INTO schema_migrations(version, applied_at)
            VALUES (1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
            """
        )
        connection.execute(
            """
            INSERT OR IGNORE INTO schema_migrations(version, applied_at)
            VALUES (2, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
            """
        )
        connection.commit()
        ensure_catalog_schema(connection)
        lineage_fks = connection.execute(
            "PRAGMA foreign_key_list(semantic_expansion_lineage)"
        ).fetchall()
        if any(row[3] == "source_observation_id" and row[2] == "observation_index"
               for row in lineage_fks):
            connection.execute(
                """INSERT OR IGNORE INTO schema_migrations(version, applied_at)
                   VALUES (3, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))"""
            )
