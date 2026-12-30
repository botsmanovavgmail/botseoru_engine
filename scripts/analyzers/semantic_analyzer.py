"""Classify Wordstat keywords with YandexGPT and persist results in SQLite.

This module does not run automatically during import. It makes external API
requests only when explicitly executed from the command line.
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))

from common.config import (  # noqa: E402
    DEFAULT_DB_PATH,
    MAX_RETRIES,
    REQUEST_TIMEOUT_SECONDS,
    get_yandex_credentials,
)
from common.database import connect, initialize_database  # noqa: E402
from scripts.storage.partitioned_wordstat_compat import use_verified_partitioned_observations  # noqa: E402

API_URL = "https://llm.api.cloud.yandex.net/foundationModels/v1/completion"
MODEL_NAME = "yandexgpt/latest"
PROMPT_VERSION = "semantic-intent-v1"
BATCH_SIZE_DEFAULT = 30
TOP_N_DEFAULT = 300

CATEGORIES = {
    "Цена",
    "Своими руками",
    "Заказать",
    "Инфо SEO",
    "Инфо Сайт",
    "Бренды",
}
TARGET_CATEGORIES = CATEGORIES - {"Бренды"}

SYSTEM_PROMPT = (
    "Ты строгий SEO-аналитик. Возвращай исключительно валидный JSON-массив "
    "объектов. Не добавляй Markdown, комментарии или текст вне JSON. "
    "Не пропускай запросы и не изменяй их написание."
)

USER_PROMPT = """Проанализируй поисковые запросы. Для каждого запроса верни ровно
один объект с полями query, category и reason. Поле query скопируй дословно
из входного списка. Не добавляй и не удаляй запросы.

Категории:
1. "Цена" — стоимость услуг SEO или создания сайта: цена, сколько стоит, прайс.
2. "Своими руками" — пользователь хочет самостоятельно сделать SEO/сайт:
   инструкции, гайды, обучение, курсы.
3. "Заказать" — пользователь ищет исполнителя для заказа SEO/создания сайта.
4. "Инфо SEO" — общие информационные вопросы о SEO.
5. "Инфо Сайт" — общие информационные вопросы о сайтах.
6. "Бренды" — поиск конкретной компании, бренда или сайта, не являющийся
   поиском услуги создания/продвижения сайта.

Учитывай смысл всего запроса, а не отдельные слова.
Примеры:
- "купить сайт" → "Заказать"
- "купить сайт ржд" → "Бренды"
- "сайт wildberries" → "Бренды"
- "что такое сео" → "Инфо SEO"
- "как создать сайт" → "Инфо Сайт"

Допустимые значения category: {categories}

Входные запросы (JSON-массив строк):
{queries}
"""


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def normalize_query(value: str) -> str:
    return " ".join(value.casefold().split())


def log_event(connection, run_id: str, event_type: str, message: str,
              details: dict[str, Any] | None = None) -> None:
    connection.execute(
        """
        INSERT INTO pipeline_events(run_id, event_type, message, details_json, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (run_id, event_type, message,
         json.dumps(details or {}, ensure_ascii=False), now_utc()),
    )


def load_target_keywords(connection, source_run_id: str | None, top_n: int):
    if source_run_id is None:
        source = connection.execute(
            """
            SELECT run_id FROM pipeline_runs
            WHERE stage = 'wordstat_collection' AND status = 'succeeded'
            ORDER BY finished_at DESC, started_at DESC LIMIT 1
            """
        ).fetchone()
        if source is None:
            raise RuntimeError("В SQLite нет успешного запуска сбора Wordstat.")
        source_run_id = source["run_id"]

    rows = connection.execute(
        """
        SELECT k.keyword_id, k.normalized_query, k.display_query,
               MAX(o.impressions) AS impressions
        FROM keyword_observations AS o
        JOIN keywords AS k ON k.keyword_id = o.keyword_id
        WHERE o.run_id = ?
        GROUP BY k.keyword_id, k.normalized_query, k.display_query
        ORDER BY impressions DESC, k.normalized_query ASC
        LIMIT ?
        """,
        (source_run_id, top_n),
    ).fetchall()

    if not rows:
        raise RuntimeError(
            f"Для запуска сбора {source_run_id} не найдено поисковых фраз."
        )
    return source_run_id, [dict(row) for row in rows]


def extract_json_array(text: str) -> list[dict[str, Any]]:
    cleaned = text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^\`\`\`(?:json)?\s*", "", cleaned, count=1, flags=re.I)
        cleaned = re.sub(r"\s*\`\`\`$", "", cleaned, count=1)
    parsed = json.loads(cleaned)
    if not isinstance(parsed, list):
        raise ValueError("Ответ модели должен быть JSON-массивом.")
    if not all(isinstance(item, dict) for item in parsed):
        raise ValueError("Каждый элемент ответа должен быть JSON-объектом.")
    return parsed


def validate_results(items: list[dict[str, Any]], batch: list[dict[str, Any]]):
    expected = {row["normalized_query"]: row for row in batch}
    received: dict[str, dict[str, Any]] = {}

    for item in items:
        query = item.get("query")
        category = item.get("category")
        reason = item.get("reason", "")
        if not isinstance(query, str) or not query.strip():
            raise ValueError("В ответе найден пустой или некорректный query.")
        key = normalize_query(query)
        if key not in expected:
            raise ValueError(f"Модель вернула неизвестный запрос: {query!r}")
        if key in received:
            raise ValueError(f"Модель повторила запрос: {query!r}")
        if category not in CATEGORIES:
            raise ValueError(f"Недопустимая категория для {query!r}: {category!r}")
        if not isinstance(reason, str):
            raise ValueError(f"Поле reason должно быть строкой: {query!r}")
        received[key] = {
            "keyword_id": expected[key]["keyword_id"],
            "query": expected[key]["display_query"],
            "category": category,
            "reason": reason.strip(),
        }

    missing = set(expected) - set(received)
    if missing:
        missing_queries = [expected[key]["display_query"] for key in sorted(missing)]
        raise ValueError(f"Модель пропустила запросы: {missing_queries[:10]}")
    return list(received.values())


def analyze_batch(session: requests.Session, batch: list[dict[str, Any]],
                  api_key: str, folder_id: str, retries: int):
    query_list = [row["display_query"] for row in batch]
    prompt = USER_PROMPT.format(
        categories=", ".join(sorted(CATEGORIES)),
        queries=json.dumps(query_list, ensure_ascii=False),
    )
    payload = {
        "modelUri": f"gpt://{folder_id}/{MODEL_NAME}",
        "completionOptions": {
            "stream": False,
            "temperature": 0.1,
            "maxTokens": "4000",
        },
        "messages": [
            {"role": "system", "text": SYSTEM_PROMPT},
            {"role": "user", "text": prompt},
        ],
    }
    headers = {
        "Authorization": f"Api-Key {api_key}",
        "Content-Type": "application/json",
    }

    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = session.post(
                API_URL, headers=headers, json=payload,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
            body = response.json()
            answer = body["result"]["alternatives"][0]["message"]["text"]
            return validate_results(extract_json_array(answer), batch)
        except (requests.RequestException, ValueError, KeyError, IndexError, TypeError) as exc:
            last_error = exc
            logging.warning("Пакет: попытка %s/%s завершилась ошибкой: %s",
                            attempt, retries, exc)
            if attempt < retries:
                time.sleep(min(2 ** (attempt - 1), 8))

    raise RuntimeError(f"Пакет не обработан после {retries} попыток: {last_error}")


def run_analysis(db_path: Path, source_run_id: str | None, top_n: int,
                 batch_size: int, retries: int,
                 partition_dir: Path | None = None) -> tuple[str, int, int]:
    if top_n < 1 or batch_size < 1 or retries < 1:
        raise ValueError("top_n, batch_size и retries должны быть положительными.")

    api_key, folder_id = get_yandex_credentials()
    initialize_database(db_path)
    analysis_run_id = "SEMANTIC-" + uuid.uuid4().hex[:16].upper()
    started = now_utc()

    with connect(db_path) as connection:
        connection.execute(
            """
            INSERT INTO pipeline_runs(run_id, stage, status, started_at, config_json)
            VALUES (?, 'semantic_analysis', 'running', ?, ?)
            """,
            (analysis_run_id, started,
             json.dumps({
                 "source_run_id": source_run_id,
                 "top_n": top_n,
                 "batch_size": batch_size,
                 "model": MODEL_NAME,
                 "prompt_version": PROMPT_VERSION,
             }, ensure_ascii=False)),
        )

    succeeded = 0
    failed = 0
    try:
        with connect(db_path) as connection:
            if partition_dir is None:
                source_run_id, keywords = load_target_keywords(
                    connection, source_run_id, top_n
                )
            else:
                with use_verified_partitioned_observations(connection, partition_dir):
                    source_run_id, keywords = load_target_keywords(
                        connection, source_run_id, top_n
                    )
            log_event(connection, analysis_run_id, "analysis_started",
                      "Начат анализ поисковых фраз.",
                      {"source_run_id": source_run_id, "keyword_count": len(keywords)})

        total_batches = (len(keywords) + batch_size - 1) // batch_size
        with requests.Session() as session:
            for offset in range(0, len(keywords), batch_size):
                batch = keywords[offset:offset + batch_size]
                batch_number = offset // batch_size + 1
                try:
                    results = analyze_batch(session, batch, api_key, folder_id, retries)
                    with connect(db_path) as connection:
                        analyzed_at = now_utc()
                        for item in results:
                            connection.execute(
                                """
                                INSERT INTO keyword_analyses(
                                    analysis_id, keyword_id, run_id, category, intent,
                                    reason, model_name, prompt_version, analyzed_at
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    str(uuid.uuid4()), item["keyword_id"],
                                    analysis_run_id, item["category"], item["category"],
                                    item["reason"], MODEL_NAME, PROMPT_VERSION, analyzed_at,
                                ),
                            )
                        log_event(
                            connection, analysis_run_id, "batch_succeeded",
                            f"Пакет {batch_number}/{total_batches} обработан.",
                            {"batch_number": batch_number, "items": len(results)},
                        )
                    succeeded += len(results)
                    logging.info("Пакет %s/%s: сохранено %s результатов.",
                                 batch_number, total_batches, len(results))
                except Exception as exc:
                    failed += len(batch)
                    with connect(db_path) as connection:
                        log_event(
                            connection, analysis_run_id, "batch_failed",
                            f"Пакет {batch_number}/{total_batches} не обработан.",
                            {"batch_number": batch_number, "items": len(batch),
                             "error": str(exc)[:1500]},
                        )
                    logging.error("Пакет %s/%s окончательно не обработан: %s",
                                  batch_number, total_batches, exc)

        final_status = "succeeded" if failed == 0 else "partial"
        with connect(db_path) as connection:
            connection.execute(
                """
                UPDATE pipeline_runs
                SET status = ?, finished_at = ?, error_summary = ?
                WHERE run_id = ?
                """,
                (final_status, now_utc(),
                 None if failed == 0 else f"Не обработано запросов: {failed}",
                 analysis_run_id),
            )
            log_event(
                connection, analysis_run_id, "analysis_finished",
                "Анализ завершён.",
                {"status": final_status, "succeeded": succeeded, "failed": failed},
            )
    except Exception as exc:
        with connect(db_path) as connection:
            connection.execute(
                """
                UPDATE pipeline_runs
                SET status = 'failed', finished_at = ?, error_summary = ?
                WHERE run_id = ?
                """,
                (now_utc(), str(exc)[:1500], analysis_run_id),
            )
            log_event(connection, analysis_run_id, "analysis_failed",
                      "Анализ завершился с критической ошибкой.",
                      {"error": str(exc)[:1500]})
        raise

    return analysis_run_id, succeeded, failed


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Classify Wordstat keywords and save analyses to SQLite."
    )
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH))
    parser.add_argument("--partitions", type=Path, help="Complete restored and catalog-verified partition directory.")
    parser.add_argument("--source-run-id",
                        help="Wordstat collection run ID; empty selects the latest successful run.")
    parser.add_argument("--top-n", type=int, default=TOP_N_DEFAULT)
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE_DEFAULT)
    parser.add_argument("--retries", type=int, default=MAX_RETRIES)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run_id, succeeded, failed = run_analysis(
        Path(args.db), args.source_run_id, args.top_n, args.batch_size, args.retries,
        args.partitions,
    )
    print(f"Analysis run: {run_id}")
    print(f"Successfully analyzed: {succeeded}")
    print(f"Failed to analyze: {failed}")
    return 0 if failed == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
