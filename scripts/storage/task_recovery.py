"""Per-task recovery state machine used by the production batch orchestrator.

The production Wordstat worker supplies durable restore, collect, stage, and
import callbacks. Import callbacks must be idempotent for a stable per-task
run ID; see the storage design document.
"""
from __future__ import annotations

import csv
import hashlib
import re
from pathlib import Path
from typing import Callable

from scripts.storage.task_errors import TaskInfrastructureError

_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")
_CSV_HEADERS = [
    "Базовый запрос",
    "Поисковая фраза",
    "Количество показов (в месяц)",
]


def task_collection_run_id(task_id: str) -> str:
    """Return a deterministic pipeline run ID for one semantic-expansion task."""
    if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
        raise ValueError("task_id contains unsupported characters")
    digest = hashlib.sha256(task_id.encode("utf-8")).hexdigest()[:20].upper()
    return f"WORDSTAT-TASK-{digest}"


def _validate_task_csv(path: Path) -> None:
    """Validate CSV structure; header-only means a valid zero-result task."""
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle, delimiter=";")
            if reader.fieldnames != _CSV_HEADERS:
                raise ValueError("task CSV has unexpected Wordstat headers")
            valid_rows = 0
            for row in reader:
                if None in row or any(value is None for value in row.values()):
                    raise ValueError("task CSV contains a malformed row")
                base_phrase = " ".join((row.get(_CSV_HEADERS[0]) or "").split())
                phrase = " ".join((row.get(_CSV_HEADERS[1]) or "").split())
                count = (row.get(_CSV_HEADERS[2]) or "").strip()
                if not base_phrase or not phrase:
                    raise ValueError("task CSV contains an incomplete observation")
                if not count.isdecimal():
                    raise ValueError("task CSV contains an invalid impressions count")
                valid_rows += 1
            # Header-only is a valid explicit zero-result response.
            # Zero-byte files and malformed rows remain invalid.
    except (OSError, UnicodeError, csv.Error) as exc:
        raise ValueError(f"task CSV cannot be read: {exc}") from exc


def _validate_task_result(path: Path, task_id: str) -> None:
    try:
        _validate_task_csv(path)
    except ValueError as exc:
        raise TaskInfrastructureError(
            f"task result validation failed for {task_id}: {exc}"
        ) from exc


def recover_or_collect_task(
    task_id: str,
    output_dir: str | Path,
    *,
    restore_result: Callable[[str, Path], Path | None],
    collect_result: Callable[[str, Path], Path | None],
    stage_result: Callable[[str, Path], object],
    import_result: Callable[[str, Path], object],
    mark_collected: Callable[[str], object],
) -> dict:
    """Restore first; otherwise collect, durably stage, then import and mark.

    The import callback receives a deterministic per-task run ID so it can
    make retries idempotent. A task is never marked collected before import.
    """
    if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
        raise ValueError("task_id contains unsupported characters")
    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)
    restore_dir = root / "restored"
    restore_dir.mkdir(parents=True, exist_ok=True)
    local_path = root / f"{task_id}.csv"

    restored = restore_result(task_id, restore_dir)
    if restored is not None:
        result_path = Path(restored)
        source = "restored"
    else:
        collected = collect_result(task_id, local_path)
        result_path = Path(collected) if collected is not None else local_path
        if not result_path.is_file() or result_path.stat().st_size == 0:
            raise RuntimeError("collector did not produce a non-empty task result")
        _validate_task_result(result_path, task_id)
        stage_result(task_id, result_path)

        # Confirm that the durable copy is independently restorable before
        # importing. A staging success without a restoreable asset fails closed.
        restored = restore_result(task_id, restore_dir)
        if restored is None:
            raise RuntimeError("staged task result is not available for restore")
        result_path = Path(restored)
        source = "collected_and_staged"

    if not result_path.is_file() or result_path.stat().st_size == 0:
        raise RuntimeError("restored task result is missing or empty")
    _validate_task_result(result_path, task_id)

    run_id = task_collection_run_id(task_id)
    import_result(run_id, result_path)
    mark_collected(task_id)
    return {
        "task_id": task_id,
        "run_id": run_id,
        "source": source,
        "result_file": str(result_path),
        "status": "collected",
    }
