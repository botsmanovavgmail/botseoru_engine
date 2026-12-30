"""Import a Wordstat CSV into the central SQLite registry."""
from __future__ import annotations

import argparse
import csv
import hashlib
import re
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))

from common.config import DEFAULT_DB_PATH, DEFAULT_REGION_ID, canonical_region_id  # noqa: E402
from common.database import initialize_database, connect  # noqa: E402

NAMESPACE = uuid.UUID("0cb09b7d-1a9b-4e31-9f31-c0b887b1261e")


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def normalize_query(value: str) -> str:
    return " ".join(value.casefold().split())


def keyword_id_for(normalized: str) -> str:
    digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:20]
    return f"KW-{digest}"


def parse_count(value: str) -> int:
    cleaned = re.sub(r"[\s\u00a0\u202f]", "", value or "")
    if not cleaned.isdigit():
        raise ValueError(f"Invalid impressions value: {value!r}")
    return int(cleaned)


def import_csv(
    csv_path: Path,
    db_path: Path = DEFAULT_DB_PATH,
    region_id: str = DEFAULT_REGION_ID,
    run_id: str | None = None,
    allow_empty: bool = False,
    *,
    durable_task: bool = False,
) -> tuple[str, int, int]:
    region_id = canonical_region_id(region_id)
    if type(durable_task) is not bool:
        raise ValueError("durable_task must be boolean")
    if run_id is not None and run_id.startswith("WORDSTAT-TASK-") and not durable_task:
        raise RuntimeError(
            "task-scoped Wordstat run IDs may only be imported by the durable "
            "restore-first worker after verified task-result restoration"
        )
    if not csv_path.exists():
        raise FileNotFoundError(csv_path)
    initialize_database(db_path)
    if run_id is None:
        file_hash = hashlib.sha256(csv_path.read_bytes()).hexdigest()[:12]
        identity = f"{csv_path.resolve()}|{file_hash}"
        run_id = "WORDSTAT-" + hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16].upper()
    timestamp = now_utc()
    imported = 0
    skipped = 0

    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=";")
        required = {
            "Базовый запрос",
            "Поисковая фраза",
            "Количество показов (в месяц)",
        }
        if not reader.fieldnames or not required.issubset(set(reader.fieldnames)):
            raise ValueError(
                "CSV headers do not match the Wordstat export format. "
                f"Expected: {', '.join(sorted(required))}"
            )

        with connect(db_path) as connection:
            existing_run = connection.execute(
                "SELECT stage, status FROM pipeline_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if existing_run and existing_run["status"] == "succeeded":
                if existing_run["stage"] != "wordstat_collection":
                    raise RuntimeError("succeeded run belongs to a different pipeline stage")
                expected_by_id = {}
                expected_normalized_by_id = {}
                for row_number, row in enumerate(reader, start=2):
                    base_phrase = " ".join((row.get("Базовый запрос") or "").split())
                    query = " ".join((row.get("Поисковая фраза") or "").split())
                    if not base_phrase or not query:
                        skipped += 1
                        continue
                    try:
                        impressions = parse_count(
                            row.get("Количество показов (в месяц)", "")
                        )
                    except ValueError:
                        skipped += 1
                        continue
                    normalized = normalize_query(query)
                    observation_id = str(uuid.uuid5(
                        NAMESPACE,
                        f"{run_id}|{base_phrase.casefold()}|{normalized}|{region_id}",
                    ))
                    candidate = (
                        keyword_id_for(normalized), base_phrase, str(region_id),
                        impressions, row_number,
                    )
                    previous = expected_by_id.get(observation_id)
                    if previous is not None and (
                        previous[0] != candidate[0]
                        or previous[1].casefold() != candidate[1].casefold()
                        or previous[2] != candidate[2]
                        or previous[3] != candidate[3]
                    ):
                        raise RuntimeError(
                            "CSV contains conflicting values for one observation identity: "
                            f"{observation_id}"
                        )
                    expected_by_id.setdefault(observation_id, candidate)
                    expected_normalized_by_id.setdefault(observation_id, normalized)
                if not expected_by_id and (not allow_empty or skipped > 0):
                    raise ValueError("CSV contains no valid Wordstat observations")
                existing_rows = connection.execute(
                    """SELECT observation_id, keyword_id, base_phrase, region_id,
                              impressions, source_row
                       FROM keyword_observations WHERE run_id = ?
                       ORDER BY observation_id""",
                    (run_id,),
                ).fetchall()
                expected_rows = [
                    (observation_id, *values)
                    for observation_id, values in sorted(expected_by_id.items())
                ]
                if [tuple(row) for row in existing_rows] != expected_rows:
                    raise RuntimeError(
                        "succeeded run observations do not exactly match the durable CSV"
                    )
                for observation_id, values in expected_by_id.items():
                    keyword = connection.execute(
                        "SELECT normalized_query FROM keywords WHERE keyword_id=?",
                        (values[0],),
                    ).fetchone()
                    if keyword is None or keyword["normalized_query"] != expected_normalized_by_id[observation_id]:
                        raise RuntimeError(
                            f"succeeded run keyword identity differs for {observation_id}"
                        )
                return run_id, 0, skipped
            if existing_run:
                connection.execute(
                    "DELETE FROM keyword_observations WHERE run_id = ?", (run_id,)
                )
                connection.execute(
                    """
                    UPDATE pipeline_runs
                    SET stage = 'wordstat_collection', status = 'running',
                        started_at = ?, finished_at = NULL, config_json = ?,
                        error_summary = NULL
                    WHERE run_id = ?
                    """,
                    (timestamp, '{"source":"csv_import"}', run_id),
                )
            else:
                connection.execute(
                    """
                    INSERT INTO pipeline_runs(run_id, stage, status, started_at, config_json)
                    VALUES (?, 'wordstat_collection', 'running', ?, ?)
                    """,
                    (run_id, timestamp, '{"source":"csv_import"}'),
                )

            seen_observations: dict[str, tuple[str, str, str, int]] = {}
            try:
                for row_number, row in enumerate(reader, start=2):
                    base_phrase = " ".join((row.get("Базовый запрос") or "").split())
                    query = " ".join((row.get("Поисковая фраза") or "").split())
                    if not base_phrase or not query:
                        skipped += 1
                        continue

                    try:
                        impressions = parse_count(
                            row.get("Количество показов (в месяц)", "")
                        )
                    except ValueError:
                        skipped += 1
                        continue

                    normalized = normalize_query(query)
                    keyword_id = keyword_id_for(normalized)
                    observation_id = str(uuid.uuid5(
                        NAMESPACE,
                        f"{run_id}|{base_phrase.casefold()}|{normalized}|{region_id}",
                    ))

                    observation_values = (
                        keyword_id, base_phrase.casefold(), str(region_id), impressions,
                    )
                    previous_values = seen_observations.get(observation_id)
                    if previous_values is not None:
                        if previous_values != observation_values:
                            raise ValueError(
                                "CSV contains conflicting values for one observation identity: "
                                f"{observation_id}"
                            )
                        # Identical duplicate rows represent one observation. Keep
                        # the first source row deterministically.
                        continue
                    seen_observations[observation_id] = observation_values

                    connection.execute(
                        """
                        INSERT OR IGNORE INTO keywords(
                            keyword_id, normalized_query, display_query,
                            first_seen_at, created_at
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (keyword_id, normalized, query, timestamp, timestamp),
                    )
                    keyword = connection.execute(
                        "SELECT normalized_query FROM keywords WHERE keyword_id=?",
                        (keyword_id,),
                    ).fetchone()
                    if keyword is None or keyword["normalized_query"] != normalized:
                        raise ValueError(
                            "keyword identity conflicts with an existing normalized query: "
                            f"{keyword_id}"
                        )
                    cursor = connection.execute(
                        """
                        INSERT OR IGNORE INTO keyword_observations(
                            observation_id, keyword_id, run_id, base_phrase,
                            region_id, impressions, collected_at, source_file, source_row
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            observation_id, keyword_id, run_id, base_phrase,
                            str(region_id), impressions, timestamp,
                            str(csv_path), row_number,
                        ),
                    )
                    imported += max(cursor.rowcount, 0)

                if imported == 0 and (not allow_empty or skipped > 0):
                    raise ValueError("CSV contains no valid Wordstat observations")

                connection.execute(
                    """
                    UPDATE pipeline_runs
                    SET status = 'succeeded', finished_at = ?
                    WHERE run_id = ?
                    """,
                    (now_utc(), run_id),
                )
            except Exception as exc:
                # Do not commit a partial observation set with a failed run.
                # A later retry is restore-first and expects the stable run ID
                # to represent either the complete CSV or no imported rows.
                # Remove both rows inserted in this attempt and any residue
                # from an earlier failed attempt before persisting failure.
                connection.execute(
                    "DELETE FROM keyword_observations WHERE run_id = ?", (run_id,)
                )
                connection.execute(
                    """
                    UPDATE pipeline_runs
                    SET status = 'failed', finished_at = ?, error_summary = ?
                    WHERE run_id = ?
                    """,
                    (now_utc(), str(exc)[:1000], run_id),
                )
                connection.commit()
                raise

    return run_id, imported, skipped


def main() -> None:
    raise SystemExit(
        "Direct Wordstat CSV import CLI is disabled. Task-scoped imports must "
        "run through scripts.collectors.semantic_expansion_durable_worker; "
        "use the protected importer callback after durable result restoration."
    )


if __name__ == "__main__":
    main()
