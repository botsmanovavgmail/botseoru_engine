"""Shared configuration for the Metalliano SEO pipeline.

Secrets are supplied through environment variables; never commit credentials.
"""
from __future__ import annotations

import os
import re
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
REPO_DIR = ROOT_DIR
DEFAULT_TOPICS_FILE = REPO_DIR / "config" / "wordstat_topics.json"
DEFAULT_DB_PATH = REPO_DIR / "data" / "registry" / "seo_pipeline.db"
DEFAULT_REGION_ID = os.getenv("YANDEX_REGION_ID", "225")


def canonical_region_id(value: str | int) -> str:
    """Validate a canonical numeric Yandex Wordstat region ID."""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError("region_id must be a canonical numeric string or integer")
    region_id = str(value)
    if not re.fullmatch(r"(?:0|[1-9][0-9]*)", region_id):
        raise ValueError(
            "region_id must contain only decimal digits, without whitespace or leading zeros"
        )
    return region_id
DEFAULT_PHRASES_PER_TOPIC = int(os.getenv("WORDSTAT_PHRASES_PER_TOPIC", "2000"))
REQUEST_TIMEOUT_SECONDS = int(os.getenv("YANDEX_REQUEST_TIMEOUT", "45"))
MAX_RETRIES = int(os.getenv("YANDEX_MAX_RETRIES", "3"))


def get_yandex_credentials() -> tuple[str, str]:
    """Return API key and folder ID, failing with an actionable message."""
    api_key = os.getenv("YANDEX_API_KEY", "").strip()
    folder_id = os.getenv("YANDEX_FOLDER_ID", "").strip()
    missing = [
        name for name, value in (
            ("YANDEX_API_KEY", api_key),
            ("YANDEX_FOLDER_ID", folder_id),
        ) if not value
    ]
    if missing:
        raise RuntimeError(
            "Missing required environment variables: " + ", ".join(missing)
        )
    return api_key, folder_id
