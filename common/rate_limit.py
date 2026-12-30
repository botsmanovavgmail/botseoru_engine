"""Conservative, persistent request throttling for external APIs."""
from __future__ import annotations

import time
import uuid
from pathlib import Path
from pathlib import Path

from common.config import DEFAULT_DB_PATH
from common.database import connect, initialize_database

WORDSTAT_SERVICE = "yandex_wordstat"


def _ensure_rate_limit_schema(db_path):
    """Avoid concurrent full-schema initialization on every reservation."""
    path = Path(db_path)
    if not path.exists():
        initialize_database(db_path)
        return
    with connect(db_path) as connection:
        exists = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='api_request_log'"
        ).fetchone()
    if exists is None:
        initialize_database(db_path)
DEFAULT_MAX_REQUESTS_PER_MINUTE = 8
DEFAULT_MAX_REQUESTS_PER_HOUR = 80
DEFAULT_MAX_REQUESTS_PER_DAY = 500
DEFAULT_MIN_INTERVAL_SECONDS = 1.1


def reserve_api_request(
    service=WORDSTAT_SERVICE,
    db_path=DEFAULT_DB_PATH,
    max_requests_per_minute=DEFAULT_MAX_REQUESTS_PER_MINUTE,
    max_requests_per_hour=DEFAULT_MAX_REQUESTS_PER_HOUR,
    max_requests_per_day=DEFAULT_MAX_REQUESTS_PER_DAY,
    min_interval_seconds=DEFAULT_MIN_INTERVAL_SECONDS,
    sleep=time.sleep,
    clock=time.time,
):
    """Wait for the rolling minute window; stop at hourly or daily budgets.

    Every reservation is written before the HTTP request, so failed attempts
    count against all budgets. The minute window is a pacing limit, not a
    reason to abandon a batch. Hourly and daily limits remain hard stops.
    """
    if min(max_requests_per_minute, max_requests_per_hour, max_requests_per_day) < 1:
        raise ValueError("API request budgets must be positive")
    if min_interval_seconds < 0:
        raise ValueError("min_interval_seconds must be >= 0")
    _ensure_rate_limit_schema(db_path)

    while True:
        wait_seconds = 0.0
        with connect(db_path) as connection:
            # Serialize the complete read-check-insert sequence. Without an
            # immediate write lock, concurrent workers can both observe spare
            # capacity and reserve beyond the configured budget.
            connection.execute("BEGIN IMMEDIATE")
            now = clock()
            # Long windows are hard safety limits. Never sleep through these
            # limits because doing so could keep a workflow alive for hours.
            for window_seconds, limit, label in (
                (3600, max_requests_per_hour, "hour"),
                (86400, max_requests_per_day, "day"),
            ):
                cutoff = now - window_seconds
                count, oldest = connection.execute(
                    "SELECT COUNT(*), MIN(requested_at) FROM api_request_log "
                    "WHERE service = ? AND requested_at > ?",
                    (service, cutoff),
                ).fetchone()
                if count >= limit:
                    retry_in = max(1, int(oldest + window_seconds - now) + 1)
                    raise RuntimeError(
                        f"{service} safety budget reached: {limit} requests per {label}; "
                        f"retry in about {retry_in} seconds"
                    )

            minute_cutoff = now - 60
            minute_count, oldest_minute = connection.execute(
                "SELECT COUNT(*), MIN(requested_at) FROM api_request_log "
                "WHERE service = ? AND requested_at > ?",
                (service, minute_cutoff),
            ).fetchone()
            if minute_count >= max_requests_per_minute:
                wait_seconds = max(
                    wait_seconds,
                    oldest_minute + 60 - now,
                )

            last = connection.execute(
                "SELECT MAX(requested_at) FROM api_request_log WHERE service = ?",
                (service,),
            ).fetchone()[0]
            if last is not None:
                wait_seconds = max(
                    wait_seconds,
                    min_interval_seconds - (now - last),
                )

            if wait_seconds <= 0:
                request_id = str(uuid.uuid4())
                connection.execute(
                    "INSERT INTO api_request_log(request_id, service, requested_at) "
                    "VALUES (?, ?, ?)",
                    (request_id, service, now),
                )
                return request_id

        # Release the SQLite connection before waiting. Re-check every window
        # after sleeping because other workflow activity may have changed them.
        sleep(wait_seconds)


def finish_api_request(
    request_id,
    outcome,
    http_status=None,
    error_summary=None,
    db_path=DEFAULT_DB_PATH,
):
    if outcome not in {"succeeded", "failed"}:
        raise ValueError("outcome must be succeeded or failed")
    _ensure_rate_limit_schema(db_path)
    with connect(db_path) as connection:
        connection.execute(
            "UPDATE api_request_log SET outcome = ?, http_status = ?, error_summary = ? "
            "WHERE request_id = ?",
            (outcome, http_status, (error_summary or "")[:500] or None, request_id),
        )


def restore_api_request_events(events, db_path=DEFAULT_DB_PATH):
    """Rehydrate request reservations from durable task intent assets.

    Recovered reservations count against all rolling budgets even when their
    original outcome is unknown. Existing rows are preserved; conflicting
    request IDs fail closed.
    """
    import math

    normalized = []
    for event in events:
        request_id = event.get("request_id")
        service = event.get("service")
        requested_at = event.get("requested_at")
        if not isinstance(request_id, str) or not request_id.strip():
            raise ValueError("recovered request_id must be a non-empty string")
        if not isinstance(service, str) or not service.strip():
            raise ValueError("recovered request service must be a non-empty string")
        if isinstance(requested_at, bool) or not isinstance(requested_at, (int, float)):
            raise ValueError("recovered requested_at must be numeric")
        if not math.isfinite(float(requested_at)):
            raise ValueError("recovered requested_at must be finite")
        normalized.append((request_id, service, float(requested_at)))

    _ensure_rate_limit_schema(db_path)
    inserted = 0
    with connect(db_path) as connection:
        # Keep conflict-check and insert atomic across concurrent restorers.
        connection.execute("BEGIN IMMEDIATE")
        for request_id, service, requested_at in normalized:
            existing = connection.execute(
                "SELECT service, requested_at FROM api_request_log WHERE request_id=?",
                (request_id,),
            ).fetchone()
            if existing is not None:
                if existing["service"] != service or float(existing["requested_at"]) != requested_at:
                    raise RuntimeError(
                        f"Recovered API request ID conflicts with local ledger: {request_id}"
                    )
                continue
            cursor = connection.execute(
                "INSERT OR IGNORE INTO api_request_log(request_id,service,requested_at) "
                "VALUES (?,?,?)",
                (request_id, service, requested_at),
            )
            inserted += cursor.rowcount
    return inserted
