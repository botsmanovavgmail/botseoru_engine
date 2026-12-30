"""Collect Wordstat top requests for topics supplied at runtime."""
from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import requests

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))

from common.database import connect  # noqa: E402
from common.config import (  # noqa: E402
    DEFAULT_DB_PATH,
    DEFAULT_PHRASES_PER_TOPIC,
    DEFAULT_REGION_ID,
    DEFAULT_TOPICS_FILE,
    REQUEST_TIMEOUT_SECONDS,
    get_yandex_credentials,
    canonical_region_id,
)
from common.rate_limit import (  # noqa: E402
    DEFAULT_MAX_REQUESTS_PER_DAY,
    DEFAULT_MAX_REQUESTS_PER_HOUR,
    DEFAULT_MAX_REQUESTS_PER_MINUTE,
    DEFAULT_MIN_INTERVAL_SECONDS,
    finish_api_request,
    reserve_api_request,
)

WORDSTAT_URL = "https://searchapi.api.cloud.yandex.net/v2/wordstat/topRequests"
MAX_PHRASES_PER_TOPIC = 2000
CSV_HEADERS = [
    "Базовый запрос",
    "Поисковая фраза",
    "Количество показов (в месяц)",
]


def parse_topics(raw: str | None, config_path: Path = DEFAULT_TOPICS_FILE) -> list[str]:
    """Parse comma/newline-separated topics or use the saved defaults."""
    if raw and raw.strip():
        values = raw.replace("\n", ",").split(",")
    else:
        if not config_path.exists():
            raise FileNotFoundError(
                f"Topics were not supplied and defaults are missing: {config_path}"
            )
        config = json.loads(config_path.read_text(encoding="utf-8"))
        values = config.get("topics", [])
    topics: list[str] = []
    seen: set[str] = set()
    for value in values:
        topic = " ".join(str(value).split()).strip()
        key = topic.casefold()
        if topic and key not in seen:
            topics.append(topic)
            seen.add(key)
    if not topics:
        raise ValueError("No topics supplied. Enter at least one search topic.")
    return topics


def parse_wordstat_count(value: object, phrase: str) -> int:
    """Normalize Wordstat int64 values, which may arrive as JSON strings."""
    if isinstance(value, str):
        normalized = value.strip()
        if not normalized.isdecimal():
            raise ValueError(f"Invalid Wordstat count for phrase {phrase!r}: {value!r}")
        value = int(normalized)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"Invalid Wordstat count for phrase {phrase!r}: {value!r}")
    return value


def collect(
    topics: list[str],
    region_id: str,
    phrases_per_topic: int,
    output_path: Path,
    db_path: Path = DEFAULT_DB_PATH,
    max_requests_per_minute: int = DEFAULT_MAX_REQUESTS_PER_MINUTE,
    max_requests_per_hour: int = DEFAULT_MAX_REQUESTS_PER_HOUR,
    max_requests_per_day: int = DEFAULT_MAX_REQUESTS_PER_DAY,
    min_request_interval: float = DEFAULT_MIN_INTERVAL_SECONDS,
    before_request: Callable[[], None] | None = None,
    on_request_reserved: Callable[[str, float], None] | None = None,
) -> int:
    region_id = canonical_region_id(region_id)
    if not callable(before_request) or not callable(on_request_reserved):
        raise RuntimeError(
            "Direct Wordstat collection is disabled: both durable before_request "
            "and on_request_reserved callbacks are required. Use a durable worker."
        )
    api_key, folder_id = get_yandex_credentials()
    headers = {
        "Authorization": f"Api-Key {api_key}",
        "Content-Type": "application/json",
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    total_rows = 0

    with requests.Session() as session, output_path.open(
        "w", newline="", encoding="utf-8-sig"
    ) as csvfile:
        writer = csv.writer(csvfile, delimiter=";")
        writer.writerow(CSV_HEADERS)

        for topic in topics:
            payload = {
                "phrase": topic,
                "numPhrases": phrases_per_topic,
                "regions": [str(region_id)],
                "folderId": folder_id,
            }
            request_id = reserve_api_request(
                db_path=db_path,
                max_requests_per_minute=max_requests_per_minute,
                max_requests_per_hour=max_requests_per_hour,
                max_requests_per_day=max_requests_per_day,
                min_interval_seconds=min_request_interval,
            )
            response = None
            try:
                try:
                    if before_request is not None:
                        before_request()
                    if on_request_reserved is not None:
                        with connect(db_path) as ledger:
                            reservation = ledger.execute(
                                "SELECT requested_at FROM api_request_log WHERE request_id=?",
                                (request_id,),
                            ).fetchone()
                        if reservation is None:
                            raise RuntimeError(
                                f"API reservation disappeared before request: {request_id}"
                            )
                        on_request_reserved(request_id, float(reservation["requested_at"]))
                except Exception as exc:
                    finish_api_request(
                        request_id, "failed", None,
                        f"pre-request durable intent failed: {exc}",
                        db_path=db_path,
                    )
                    raise
                response = session.post(
                    WORDSTAT_URL,
                    headers=headers,
                    json=payload,
                    timeout=REQUEST_TIMEOUT_SECONDS,
                )
                response.raise_for_status()
                body = response.json()
                if not isinstance(body, dict) or not isinstance(body.get("results"), list):
                    raise ValueError("Invalid Wordstat response: expected a results array")
                results = body["results"]
                for item in results:
                    if not isinstance(item, dict):
                        raise ValueError("Invalid Wordstat response: result item must be an object")
                    phrase_value = item.get("phrase")
                    if not isinstance(phrase_value, str) or not phrase_value.strip():
                        raise ValueError("Invalid Wordstat response: result item has no valid phrase")
                    phrase = phrase_value.strip()
                    if "count" not in item:
                        raise ValueError(
                            f"Invalid Wordstat response: count is missing for phrase {phrase!r}"
                        )
                    count = parse_wordstat_count(item["count"], phrase)
                    writer.writerow([topic, phrase, count])
                    total_rows += 1
                csvfile.flush()
                finish_api_request(
                    request_id, "succeeded", getattr(response, "status_code", None),
                    db_path=db_path,
                )
                print(f"[OK] {topic}: {len(results)} phrases")
            except (requests.RequestException, ValueError, KeyError) as exc:
                # The request may have reached Yandex even when the client saw
                # a timeout, transport error, or malformed response. Retrying
                # could create another paid request and duplicate CSV rows.
                finish_api_request(
                    request_id, "failed", getattr(response, "status_code", None),
                    str(exc), db_path=db_path,
                )
                raise RuntimeError(
                    f"Wordstat collection failed for topic {topic!r}; "
                    "automatic retry is disabled because request completion is ambiguous"
                ) from exc

    return total_rows


def main() -> None:
    raise SystemExit(
        "Direct Wordstat collection is disabled because it bypasses durable "
        "task-level request recording. Use "
        "scripts.collectors.durable_wordstat_collection_worker instead."
    )


if __name__ == "__main__":
    main()
