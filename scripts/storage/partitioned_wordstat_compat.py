"""Compatibility context for existing SQLite consumers of Wordstat observations.

Callers keep their normal registry connection (including write access where
needed) and temporarily shadow only ``keyword_observations`` with a verified
partition-backed TEMP table. All other registry tables and transaction
behavior remain on the caller's connection.
"""
from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Iterator
import sqlite3

from scripts.storage.partitioned_wordstat import populate_partitioned_observations


@contextmanager
def use_partitioned_observations(
    connection: sqlite3.Connection,
    partition_dir: str | Path,
    *,
    batch_size: int = 1000,
) -> Iterator[sqlite3.Connection]:
    """Temporarily replace unqualified observation reads on ``connection``.

    The registry connection is not reopened, attached, or made read-only.
    Existing SQL such as ``FROM keyword_observations`` therefore continues to
    work, while writes to other registry tables still target the main database.
    The TEMP table is removed on exit, including exceptional exits.

    This context must not be nested on the same connection. It deliberately
    does not create workload indexes yet; their cost and query-plan benefit
    must be benchmarked against representative corpus sizes first.
    """
    existing = connection.execute(
        "SELECT type FROM sqlite_temp_master WHERE name='keyword_observations'"
    ).fetchone()
    if existing is not None:
        raise RuntimeError("Partition-backed observations are already active on this connection")

    populated = False
    try:
        populate_partitioned_observations(
            connection, partition_dir, batch_size=batch_size
        )
        populated = True
        yield connection
    finally:
        if populated:
            connection.execute("DROP TABLE IF EXISTS temp.keyword_observations")


@contextmanager
def use_verified_partitioned_observations(
    connection: sqlite3.Connection,
    partition_dir: str | Path,
    *,
    batch_size: int = 1000,
) -> Iterator[sqlite3.Connection]:
    """Activate the TEMP compatibility table only after exact registry parity.

    The caller must pass the complete restored partition corpus. The catalog
    gate runs before TEMP population and before the caller starts a transaction.
    """
    from scripts.storage.observation_catalog import verify_partition_catalog

    verify_partition_catalog(connection, partition_dir)
    with use_partitioned_observations(
        connection, partition_dir, batch_size=batch_size
    ) as active:
        yield active
