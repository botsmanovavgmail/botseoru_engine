from __future__ import annotations

import json
import shutil
import sqlite3
from pathlib import Path

import pytest

from common.database import connect, initialize_database
from scripts.importers import partitioned_wordstat_backend as backend
from scripts.importers.partitioned_wordstat_importer import publish_partitioned_import
from scripts.importers.partitioned_wordstat_backend import (
    build_partitioned_import_callbacks,
    finalize_registry_import,
    prepare_registry_import,
    register_exported_partition,
    verify_partition_catalog,
)
from scripts.storage.partitioned_wordstat import export_run_partition


HEADERS = "Базовый запрос;Поисковая фраза;Количество показов (в месяц)\n"


def _csv(path: Path, rows: str) -> Path:
    path.write_text(HEADERS + rows, encoding="utf-8")
    return path


def _prepare(tmp_path: Path, run_id: str = "WORDSTAT-TEST-001"):
    db = tmp_path / "registry.sqlite"
    source = _csv(tmp_path / "source.csv", "стол;стол металлический;1 250\nстол;стол лофт;420\n")
    prepared = prepare_registry_import(source, db, "region-1", run_id)
    return db, source, prepared


def _export_and_register(db: Path, source: Path, tmp_path: Path, run_id: str):
    partition_dir = tmp_path / "partitions"
    metadata = export_run_partition(db, partition_dir, run_id)
    partition_path = partition_dir / metadata["file"]
    locator = f"gh://Metallianoru/scripts/releases/tag/wordstat-{run_id}"
    registered = register_exported_partition(
        db, partition_metadata=metadata, partition_path=partition_path,
        storage_locator=locator, verified_at="2026-12-20T00:00:00Z",
    )
    assert registered == "registered"
    verified = verify_partition_catalog(
        db, partition_metadata=metadata, storage_locator=locator,
    )
    return metadata, locator, verified


def test_prepare_export_catalog_finalize(tmp_path):
    db, source, prepared = _prepare(tmp_path)
    assert prepared["status"] == "running"
    assert prepared["rows"] == 2

    metadata, locator, verified = _export_and_register(
        db, source, tmp_path, prepared["run_id"],
    )
    assert verified["rows"] == 2
    result = finalize_registry_import(
        db, run_id=prepared["run_id"], source_sha256=prepared["source_sha256"],
        partition_metadata=metadata, storage_locator=locator,
        partition_path=tmp_path / "partitions" / metadata["file"],
    )
    assert result == {"run_id": prepared["run_id"], "status": "succeeded", "rows": 2}
    with connect(db) as connection:
        status = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id=?", (prepared["run_id"],)
        ).fetchone()[0]
    assert status == "succeeded"


def test_exact_retry_preserves_original_observations_and_timestamps(tmp_path):
    db, source, first = _prepare(tmp_path)
    with connect(db) as connection:
        before = [tuple(row) for row in connection.execute(
            """SELECT observation_id, collected_at, source_file, impressions
               FROM keyword_observations WHERE run_id=? ORDER BY observation_id""",
            (first["run_id"],),
        )]
    retry = prepare_registry_import(source, db, "region-1", first["run_id"])
    with connect(db) as connection:
        after = [tuple(row) for row in connection.execute(
            """SELECT observation_id, collected_at, source_file, impressions
               FROM keyword_observations WHERE run_id=? ORDER BY observation_id""",
            (first["run_id"],),
        )]
    assert retry["action"] == "verified_existing"
    assert before == after


def test_same_run_different_source_fails_closed(tmp_path):
    db, source, first = _prepare(tmp_path)
    changed = _csv(tmp_path / "changed.csv", "стол;стол металлический;999\n")
    with pytest.raises(RuntimeError, match="different or unknown CSV source"):
        prepare_registry_import(changed, db, "region-1", first["run_id"])



def test_exact_retry_rejects_mutated_original_timestamp_or_source_file(tmp_path):
    db, source, first = _prepare(tmp_path)
    with connect(db) as connection:
        connection.execute(
            "UPDATE keyword_observations SET collected_at='2099-01-01T00:00:00Z' WHERE run_id=?",
            (first["run_id"],),
        )
    with pytest.raises(RuntimeError, match="timestamps or source_file"):
        prepare_registry_import(source, db, "region-1", first["run_id"])

    # Restore the original database values from the immutable run marker only
    # by rebuilding the test fixture; a source-file mutation is independently
    # rejected by the same provenance gate.
    second_root = tmp_path / "second"
    second_root.mkdir()
    db2, source2, second = _prepare(second_root)
    with connect(db2) as connection:
        connection.execute(
            "UPDATE keyword_observations SET source_file='tampered.csv' WHERE run_id=?",
            (second["run_id"],),
        )
    with pytest.raises(RuntimeError, match="timestamps or source_file"):
        prepare_registry_import(source2, db2, "region-1", second["run_id"])


def test_finalize_refuses_missing_catalog(tmp_path):
    db, _source, prepared = _prepare(tmp_path)
    partition_dir = tmp_path / "partitions"
    metadata = export_run_partition(db, partition_dir, prepared["run_id"])
    with pytest.raises(RuntimeError, match="catalog entry"):
        finalize_registry_import(
            db, run_id=prepared["run_id"], source_sha256=prepared["source_sha256"],
            partition_metadata=metadata, storage_locator="gh://missing",
            partition_path=partition_dir / metadata["file"],
        )


def test_empty_partition_can_be_registered_and_finalized(tmp_path):
    db = tmp_path / "registry.sqlite"
    initialize_database(db)
    source = _csv(tmp_path / "empty.csv", "")
    prepared = prepare_registry_import(
        source, db, "region-1", "WORDSTAT-EMPTY-001", allow_empty=True,
    )
    partition_dir = tmp_path / "partitions"
    metadata = export_run_partition(db, partition_dir, prepared["run_id"])
    locator = "gh://Metallianoru/scripts/releases/tag/wordstat-WORDSTAT-EMPTY-001"
    register_exported_partition(
        db, partition_metadata=metadata,
        partition_path=partition_dir / metadata["file"],
        storage_locator=locator, verified_at="2026-12-20T00:00:00Z",
    )
    verify_partition_catalog(db, partition_metadata=metadata, storage_locator=locator)
    result = finalize_registry_import(
        db, run_id=prepared["run_id"], source_sha256=prepared["source_sha256"],
        partition_metadata=metadata, storage_locator=locator,
        partition_path=tmp_path / "partitions" / metadata["file"],
    )
    assert result["status"] == "succeeded"
    assert result["rows"] == 0


def test_legacy_succeeded_run_is_not_accepted_as_partitioned_retry(tmp_path):
    db = tmp_path / "registry.sqlite"
    initialize_database(db)
    source = _csv(tmp_path / "source.csv", "стол;стол металлический;10\n")
    with connect(db) as connection:
        connection.execute(
            """INSERT INTO pipeline_runs(run_id, stage, status, started_at, finished_at, config_json)
               VALUES ('WORDSTAT-LEGACY', 'wordstat_collection', 'succeeded',
                       '2026-12-19T00:00:00Z', '2026-12-19T00:01:00Z', ?)""",
            (json.dumps({"source": "csv_import"}),),
        )
    with pytest.raises(RuntimeError, match="different or unknown CSV source"):
        prepare_registry_import(source, db, "region-1", "WORDSTAT-LEGACY")



def test_exact_retry_after_finalization_is_idempotent(tmp_path):
    db, source, prepared = _prepare(tmp_path)
    metadata, locator, _verified = _export_and_register(
        db, source, tmp_path, prepared["run_id"],
    )
    first = finalize_registry_import(
        db, run_id=prepared["run_id"], source_sha256=prepared["source_sha256"],
        partition_metadata=metadata, storage_locator=locator,
        partition_path=tmp_path / "partitions" / metadata["file"],
    )
    retry_prepare = prepare_registry_import(source, db, "region-1", prepared["run_id"])
    retry_finalize = finalize_registry_import(
        db, run_id=prepared["run_id"], source_sha256=prepared["source_sha256"],
        partition_metadata=metadata, storage_locator=locator,
        partition_path=tmp_path / "partitions" / metadata["file"],
    )
    assert retry_prepare["action"] == "verified_existing_succeeded"
    assert retry_prepare["status"] == "succeeded"
    assert retry_finalize == first


def test_conflicting_duplicate_csv_observation_fails_before_registry_write(tmp_path):
    db = tmp_path / "registry.sqlite"
    source = _csv(
        tmp_path / "duplicates.csv",
        "стол;стол металлический;100\nстол;СТОЛ МЕТАЛЛИЧЕСКИЙ;999\n",
    )
    with pytest.raises(ValueError, match="conflicting values for one observation identity"):
        prepare_registry_import(source, db, "region-1", "WORDSTAT-DUP-CONFLICT")
    with connect(db) as connection:
        run_count = connection.execute(
            "SELECT COUNT(*) FROM pipeline_runs WHERE run_id=?",
            ("WORDSTAT-DUP-CONFLICT",),
        ).fetchone()[0]
        observation_count = connection.execute(
            "SELECT COUNT(*) FROM keyword_observations WHERE run_id=?",
            ("WORDSTAT-DUP-CONFLICT",),
        ).fetchone()[0]
    assert run_count == 0
    assert observation_count == 0


def test_identical_duplicate_csv_observation_keeps_first_row(tmp_path):
    db = tmp_path / "registry.sqlite"
    source = _csv(
        tmp_path / "duplicates.csv",
        "стол;стол металлический;100\nстол;СТОЛ МЕТАЛЛИЧЕСКИЙ;100\n",
    )
    prepared = prepare_registry_import(source, db, "region-1", "WORDSTAT-DUP-EXACT")
    assert prepared["rows"] == 1
    with connect(db) as connection:
        row = connection.execute(
            "SELECT impressions, source_row FROM keyword_observations WHERE run_id=?",
            (prepared["run_id"],),
        ).fetchone()
    assert tuple(row) == (100, 2)



def test_concrete_callbacks_complete_pipeline_with_fake_release(tmp_path, monkeypatch):
    source = _csv(
        tmp_path / "source.csv",
        "стол;стол металлический;1250\nстол;стол лофт;420\n",
    )
    db = tmp_path / "registry.sqlite"
    remote_root = tmp_path / "fake-remote"

    def fake_upload(repo, run_id, partition_file, runner=None, source_sha256=None):
        target_dir = remote_root / run_id
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / partition_file.name
        shutil.copy2(partition_file, target)
        import hashlib
        digest = hashlib.sha256(target.read_bytes()).hexdigest()
        manifest = {
            "schema_version": 2,
            "run_id": run_id,
            "file": target.name,
            "size_bytes": target.stat().st_size,
            "sha256": digest,
            "source_sha256": source_sha256,
        }
        (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        upload_calls["count"] += 1
        if upload_calls["count"] == 1:
            raise RuntimeError("simulated crash after remote asset publication")
        return manifest

    def fake_download(repo, run_id, destination_dir, runner=None, return_manifest=False):
        destination = Path(destination_dir)
        destination.mkdir(parents=True, exist_ok=True)
        source_file = next((remote_root / run_id).glob("*.sqlite"))
        restored = destination / source_file.name
        shutil.copy2(source_file, restored)
        if return_manifest:
            manifest = json.loads((remote_root / run_id / "manifest.json").read_text(encoding="utf-8"))
            return restored, manifest
        return restored

    monkeypatch.setattr(backend, "partition_release_exists", lambda repo, run_id, runner=None: (remote_root / run_id).exists())
    monkeypatch.setattr(backend, "upload_release_partition", fake_upload)
    monkeypatch.setattr(backend, "download_release_partition", fake_download)
    callbacks = build_partitioned_import_callbacks(
        db, "region-1", "Metallianoru/scripts",
        tmp_path / "partitions", tmp_path / "remote-verify",
    )
    result = publish_partitioned_import(
        source, "WORDSTAT-CALLBACK-001", **callbacks,
    )
    assert result["status"] == "succeeded"
    assert result["partition"]["rows"] == 2
    with connect(db) as connection:
        status = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id='WORDSTAT-CALLBACK-001'"
        ).fetchone()[0]
    assert status == "succeeded"



def test_finalizer_detects_registry_value_drift_after_catalog_registration(tmp_path):
    db, source, prepared = _prepare(tmp_path)
    metadata, locator, _verified = _export_and_register(
        db, source, tmp_path, prepared["run_id"],
    )
    with connect(db) as connection:
        connection.execute(
            "UPDATE keyword_observations SET impressions = impressions + 1 WHERE run_id = ?",
            (prepared["run_id"],),
        )
    with pytest.raises(RuntimeError, match="values differ from final partition"):
        finalize_registry_import(
            db, run_id=prepared["run_id"], source_sha256=prepared["source_sha256"],
            partition_metadata=metadata, storage_locator=locator,
            partition_path=tmp_path / "partitions" / metadata["file"],
        )
    with connect(db) as connection:
        status = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id = ?", (prepared["run_id"],)
        ).fetchone()[0]
    assert status == "running"



def test_concrete_callbacks_retry_after_remote_upload_was_published(tmp_path, monkeypatch):
    source = _csv(tmp_path / "source.csv", "стол;стол металлический;1250\n")
    db = tmp_path / "registry.sqlite"
    remote_root = tmp_path / "fake-remote"
    upload_calls = {"count": 0}

    def fake_upload(repo, run_id, partition_file, runner=None, source_sha256=None):
        target_dir = remote_root / run_id
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / partition_file.name
        shutil.copy2(partition_file, target)
        import hashlib
        digest = hashlib.sha256(target.read_bytes()).hexdigest()
        manifest = {
            "schema_version": 2,
            "run_id": run_id,
            "file": target.name,
            "size_bytes": target.stat().st_size,
            "sha256": digest,
            "source_sha256": source_sha256,
        }
        (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        upload_calls["count"] += 1
        if upload_calls["count"] == 1:
            raise RuntimeError("simulated crash after remote asset publication")
        return manifest

    def fake_download(repo, run_id, destination_dir, runner=None, return_manifest=False):
        destination = Path(destination_dir)
        destination.mkdir(parents=True, exist_ok=True)
        source_file = next((remote_root / run_id).glob("*.sqlite"))
        restored = destination / source_file.name
        shutil.copy2(source_file, restored)
        if return_manifest:
            manifest = json.loads((remote_root / run_id / "manifest.json").read_text(encoding="utf-8"))
            return restored, manifest
        return restored

    monkeypatch.setattr(backend, "partition_release_exists", lambda repo, run_id, runner=None: (remote_root / run_id).exists())
    monkeypatch.setattr(backend, "upload_release_partition", fake_upload)
    monkeypatch.setattr(backend, "download_release_partition", fake_download)
    callbacks = build_partitioned_import_callbacks(
        db, "region-1", "Metallianoru/scripts",
        tmp_path / "partitions", tmp_path / "remote-verify",
    )
    with pytest.raises(RuntimeError, match="after remote asset publication"):
        publish_partitioned_import(source, "WORDSTAT-RETRY-001", **callbacks)

    with connect(db) as connection:
        status = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id='WORDSTAT-RETRY-001'"
        ).fetchone()[0]
    assert status == "running"

    result = publish_partitioned_import(
        source, "WORDSTAT-RETRY-001", **callbacks,
    )
    assert result["status"] == "succeeded"
    assert result["remote_manifest"]["schema_version"] == 2
    assert result["remote_manifest"]["source_sha256"] == backend._sha256(source)
    assert upload_calls["count"] == 2



def test_catalog_registration_compares_registry_after_write_lock(tmp_path):
    import threading
    import time

    db, _source, prepared = _prepare(tmp_path)
    partition_dir = tmp_path / "partitions"
    metadata = export_run_partition(db, partition_dir, prepared["run_id"])
    partition_path = partition_dir / metadata["file"]
    locator = f"gh://Metallianoru/scripts/releases/tag/wordstat-{prepared['run_id']}"
    lock_acquired = threading.Event()
    release_lock = threading.Event()
    registration_started = threading.Event()
    outcome = {}

    def mutate_registry_under_lock():
        with connect(db) as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "UPDATE keyword_observations SET impressions=impressions+1 WHERE run_id=?",
                (prepared["run_id"],),
            )
            lock_acquired.set()
            assert release_lock.wait(timeout=5)

    def register_after_lock():
        registration_started.set()
        try:
            register_exported_partition(
                db, partition_metadata=metadata, partition_path=partition_path,
                storage_locator=locator,
            )
        except Exception as exc:
            outcome["error"] = exc
        else:
            outcome["registered"] = True

    blocker = threading.Thread(target=mutate_registry_under_lock)
    blocker.start()
    assert lock_acquired.wait(timeout=5)
    writer = threading.Thread(target=register_after_lock)
    writer.start()
    assert registration_started.wait(timeout=5)
    time.sleep(0.1)
    release_lock.set()
    blocker.join(timeout=5)
    writer.join(timeout=5)
    assert not blocker.is_alive()
    assert not writer.is_alive()
    assert "registered" not in outcome
    assert isinstance(outcome.get("error"), RuntimeError)
    assert "partition rows do not exactly match registry observations" in str(outcome["error"])
    with connect(db) as connection:
        count = connection.execute(
            "SELECT COUNT(*) FROM observation_partitions WHERE run_id=?",
            (prepared["run_id"],),
        ).fetchone()[0]
    assert count == 0


def test_catalog_registration_exact_retry_preserves_first_verified_at(tmp_path):
    db, _source, prepared = _prepare(tmp_path)
    partition_dir = tmp_path / "partitions"
    metadata = export_run_partition(db, partition_dir, prepared["run_id"])
    path = partition_dir / metadata["file"]
    locator = f"gh://Metallianoru/scripts/releases/tag/wordstat-{prepared['run_id']}"
    first = register_exported_partition(
        db, partition_metadata=metadata, partition_path=path,
        storage_locator=locator, verified_at="2026-12-20T01:00:00Z",
    )
    second = register_exported_partition(
        db, partition_metadata=metadata, partition_path=path,
        storage_locator=locator, verified_at="2026-12-20T02:00:00Z",
    )
    assert first == "registered"
    assert second == "already_registered"
    with connect(db) as connection:
        verified_at = connection.execute(
            "SELECT verified_at FROM observation_partitions WHERE run_id=?",
            (prepared["run_id"],),
        ).fetchone()[0]
    assert verified_at == "2026-12-20T01:00:00Z"



def test_concrete_callbacks_retry_after_catalog_registration_before_finalize(tmp_path, monkeypatch):
    source = _csv(tmp_path / "source.csv", "стол;стол металлический;1250\n")
    db = tmp_path / "registry.sqlite"
    remote_root = tmp_path / "fake-remote"

    def fake_upload(repo, run_id, partition_file, runner=None, source_sha256=None):
        target_dir = remote_root / run_id
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / partition_file.name
        shutil.copy2(partition_file, target)
        import hashlib
        digest = hashlib.sha256(target.read_bytes()).hexdigest()
        manifest = {
            "schema_version": 2,
            "run_id": run_id,
            "file": target.name,
            "size_bytes": target.stat().st_size,
            "sha256": digest,
            "source_sha256": source_sha256,
        }
        (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        return manifest

    def fake_download(repo, run_id, destination_dir, runner=None, return_manifest=False):
        destination = Path(destination_dir)
        destination.mkdir(parents=True, exist_ok=True)
        source_file = next((remote_root / run_id).glob("*.sqlite"))
        restored = destination / source_file.name
        shutil.copy2(source_file, restored)
        if return_manifest:
            manifest = json.loads((remote_root / run_id / "manifest.json").read_text(encoding="utf-8"))
            return restored, manifest
        return restored

    monkeypatch.setattr(backend, "partition_release_exists", lambda repo, run_id, runner=None: (remote_root / run_id).exists())
    monkeypatch.setattr(backend, "upload_release_partition", fake_upload)
    monkeypatch.setattr(backend, "download_release_partition", fake_download)
    callbacks = build_partitioned_import_callbacks(
        db, "region-1", "Metallianoru/scripts",
        tmp_path / "partitions", tmp_path / "remote-verify",
    )
    finalizer = callbacks["finalize_run"]

    def fail_after_catalog(*args):
        raise RuntimeError("simulated crash after catalog registration")

    callbacks["finalize_run"] = fail_after_catalog
    with pytest.raises(RuntimeError, match="after catalog registration"):
        publish_partitioned_import(source, "WORDSTAT-CATALOG-RETRY-001", **callbacks)

    with connect(db) as connection:
        status = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id='WORDSTAT-CATALOG-RETRY-001'"
        ).fetchone()[0]
        catalog_count = connection.execute(
            "SELECT COUNT(*) FROM observation_partitions WHERE run_id='WORDSTAT-CATALOG-RETRY-001'"
        ).fetchone()[0]
    assert status == "running"
    assert catalog_count == 1

    callbacks["finalize_run"] = finalizer
    result = publish_partitioned_import(
        source, "WORDSTAT-CATALOG-RETRY-001", **callbacks,
    )
    assert result["status"] == "succeeded"


def test_concrete_callbacks_accept_valid_zero_observation_result(tmp_path, monkeypatch):
    source = _csv(tmp_path / "zero.csv", "")
    db = tmp_path / "registry.sqlite"
    remote_root = tmp_path / "fake-remote"

    def fake_upload(repo, run_id, partition_file, runner=None, source_sha256=None):
        target_dir = remote_root / run_id
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / partition_file.name
        shutil.copy2(partition_file, target)
        import hashlib
        digest = hashlib.sha256(target.read_bytes()).hexdigest()
        manifest = {
            "schema_version": 2,
            "run_id": run_id,
            "file": target.name,
            "size_bytes": target.stat().st_size,
            "sha256": digest,
            "source_sha256": source_sha256,
        }
        (target_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        return manifest

    def fake_download(repo, run_id, destination_dir, runner=None, return_manifest=False):
        destination = Path(destination_dir)
        destination.mkdir(parents=True, exist_ok=True)
        source_file = next((remote_root / run_id).glob("*.sqlite"))
        restored = destination / source_file.name
        shutil.copy2(source_file, restored)
        if return_manifest:
            manifest = json.loads((remote_root / run_id / "manifest.json").read_text(encoding="utf-8"))
            return restored, manifest
        return restored

    monkeypatch.setattr(backend, "partition_release_exists", lambda repo, run_id, runner=None: (remote_root / run_id).exists())
    monkeypatch.setattr(backend, "upload_release_partition", fake_upload)
    monkeypatch.setattr(backend, "download_release_partition", fake_download)
    callbacks = build_partitioned_import_callbacks(
        db, "region-1", "Metallianoru/scripts",
        tmp_path / "partitions", tmp_path / "remote-verify",
    )
    result = publish_partitioned_import(
        source, "WORDSTAT-CALLBACK-EMPTY-001", **callbacks,
    )
    assert result["status"] == "succeeded"
    assert result["partition"]["rows"] == 0
    with connect(db) as connection:
        run = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id='WORDSTAT-CALLBACK-EMPTY-001'"
        ).fetchone()
        count = connection.execute(
            "SELECT COUNT(*) FROM keyword_observations WHERE run_id='WORDSTAT-CALLBACK-EMPTY-001'"
        ).fetchone()[0]
    assert run["status"] == "succeeded"
    assert count == 0


def test_finalizer_waits_for_registry_writer_then_rejects_stale_partition(tmp_path):
    import threading
    import time

    db, _source, prepared = _prepare(tmp_path)
    metadata, locator, _verified = _export_and_register(
        db, tmp_path / "source.csv", tmp_path, prepared["run_id"],
    )
    lock_acquired = threading.Event()
    release_lock = threading.Event()
    finalizer_started = threading.Event()
    outcome = {}

    def mutate_registry_under_lock():
        with connect(db) as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "UPDATE keyword_observations SET impressions=impressions+1 WHERE run_id=?",
                (prepared["run_id"],),
            )
            lock_acquired.set()
            assert release_lock.wait(timeout=5)

    def finalize_after_lock():
        finalizer_started.set()
        try:
            outcome["result"] = finalize_registry_import(
                db, run_id=prepared["run_id"], source_sha256=prepared["source_sha256"],
                partition_metadata=metadata, storage_locator=locator,
                partition_path=tmp_path / "partitions" / metadata["file"],
            )
        except Exception as exc:
            outcome["error"] = exc

    blocker = threading.Thread(target=mutate_registry_under_lock)
    blocker.start()
    assert lock_acquired.wait(timeout=5)
    finalizer = threading.Thread(target=finalize_after_lock)
    finalizer.start()
    assert finalizer_started.wait(timeout=5)
    time.sleep(0.1)
    release_lock.set()
    blocker.join(timeout=5)
    finalizer.join(timeout=5)
    assert not blocker.is_alive()
    assert not finalizer.is_alive()
    assert "result" not in outcome
    assert isinstance(outcome.get("error"), RuntimeError)
    assert "values differ from final partition" in str(outcome["error"])
    with connect(db) as connection:
        status = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id=?", (prepared["run_id"],)
        ).fetchone()[0]
    assert status == "running"


def test_finalizer_rehashes_partition_after_database_verification(tmp_path, monkeypatch):
    db, _source, prepared = _prepare(tmp_path)
    metadata, locator, _verified = _export_and_register(
        db, tmp_path / "source.csv", tmp_path, prepared["run_id"],
    )
    partition_path = tmp_path / "partitions" / metadata["file"]
    original_sha256 = backend._sha256
    calls = {"count": 0}

    def mutate_after_initial_hash(path):
        digest = original_sha256(path)
        calls["count"] += 1
        if calls["count"] == 1:
            with Path(path).open("ab") as stream:
                stream.write(b"tamper-after-initial-hash")
        return digest

    monkeypatch.setattr(backend, "_sha256", mutate_after_initial_hash)
    with pytest.raises(RuntimeError, match="different SHA-256|changed during verification"):
        finalize_registry_import(
            db, run_id=prepared["run_id"], source_sha256=prepared["source_sha256"],
            partition_metadata=metadata, storage_locator=locator,
            partition_path=partition_path,
        )
    with connect(db) as connection:
        status = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id=?", (prepared["run_id"],)
        ).fetchone()[0]
    assert status == "running"

def test_catalog_schema_ddl_runs_before_registration_and_verification_transactions(tmp_path, monkeypatch):
    db, _source, prepared = _prepare(tmp_path)
    partition_dir = tmp_path / "partitions"
    metadata = export_run_partition(db, partition_dir, prepared["run_id"])
    partition_path = partition_dir / metadata["file"]
    locator = f"gh://Metallianoru/scripts/releases/tag/wordstat-{prepared['run_id']}"
    original = backend.ensure_catalog_schema
    transaction_states = []

    def observe_schema_setup(connection):
        transaction_states.append(connection.in_transaction)
        return original(connection)

    monkeypatch.setattr(backend, "ensure_catalog_schema", observe_schema_setup)
    register_exported_partition(
        db, partition_metadata=metadata, partition_path=partition_path,
        storage_locator=locator,
    )
    verify_partition_catalog(
        db, partition_metadata=metadata, storage_locator=locator,
    )
    assert transaction_states == [False, False]


def test_registry_snapshot_rollback_recreates_different_partition_bytes(tmp_path, monkeypatch):
    """A remote immutable partition cannot be regenerated from an older registry snapshot."""
    db = tmp_path / "registry.sqlite"
    initialize_database(db)
    snapshot = tmp_path / "registry-before-import.sqlite"
    shutil.copy2(db, snapshot)
    source = _csv(tmp_path / "source.csv", "стол;стол металлический;1250\n")
    timestamps = iter([
        "2026-12-26T10:00:00.000001Z",
        "2026-12-26T10:05:00.000001Z",
    ])
    monkeypatch.setattr(backend, "now_utc", lambda: next(timestamps))

    first = prepare_registry_import(source, db, "region-1", "WORDSTAT-SNAPSHOT-ROLLBACK")
    first_dir = tmp_path / "first-run-partitions"
    first_metadata = export_run_partition(db, first_dir, first["run_id"])
    first_bytes = (first_dir / first_metadata["file"]).read_bytes()

    # Simulate a runner crash after the immutable Release was published but
    # before the updated central registry snapshot became durable.
    shutil.copy2(snapshot, db)
    second = prepare_registry_import(source, db, "region-1", "WORDSTAT-SNAPSHOT-ROLLBACK")
    second_dir = tmp_path / "retry-run-partitions"
    second_metadata = export_run_partition(db, second_dir, second["run_id"])
    second_bytes = (second_dir / second_metadata["file"]).read_bytes()

    assert first["source_sha256"] == second["source_sha256"]
    assert first_metadata["run_id"] == second_metadata["run_id"]
    assert first_metadata["sha256"] != second_metadata["sha256"]
    assert first_bytes != second_bytes

def test_snapshot_rollback_adopts_published_partition_without_rewriting_bytes(tmp_path, monkeypatch):
    source = _csv(tmp_path / "durable-result.csv", "стол;стол металлический;1250\n")
    db = tmp_path / "registry.sqlite"
    initialize_database(db)
    before_import = tmp_path / "registry-before-import.sqlite"
    shutil.copy2(db, before_import)
    remote_root = tmp_path / "fake-remote"
    timestamps = iter([
        "2026-12-26T10:00:00.000001Z",
        "2026-12-26T10:05:00.000001Z",
        "2026-12-26T10:06:00.000001Z",
    ])
    monkeypatch.setattr(backend, "now_utc", lambda: next(timestamps))
    upload_calls = {"count": 0}

    def fake_exists(repo, run_id, runner=None):
        return (remote_root / run_id).is_dir()

    def fake_upload(repo, run_id, partition_file, runner=None, source_sha256=None):
        target_dir = remote_root / run_id
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / partition_file.name
        digest = backend._sha256(partition_file)
        if target.exists():
            if backend._sha256(target) != digest:
                raise RuntimeError("immutable fake Release rejects different partition bytes")
        else:
            shutil.copy2(partition_file, target)
        upload_calls["count"] += 1
        manifest = {
            "schema_version": 2, "run_id": run_id, "file": target.name,
            "size_bytes": target.stat().st_size, "sha256": backend._sha256(target),
            "source_sha256": source_sha256,
        }
        manifest_path = target.with_name(target.name + ".manifest.json")
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        if upload_calls["count"] == 1:
            raise RuntimeError("simulated runner crash after complete remote partition publication")
        return manifest

    def fake_download(repo, run_id, destination_dir, runner=None, return_manifest=False):
        destination = Path(destination_dir)
        destination.mkdir(parents=True, exist_ok=True)
        source_dir = remote_root / run_id
        source_file = next(source_dir.glob("*.sqlite"))
        manifest_file = source_dir / (source_file.name + ".manifest.json")
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
        if (manifest.get("run_id") != run_id
                or manifest.get("file") != source_file.name
                or manifest.get("sha256") != backend._sha256(source_file)
                or manifest.get("size_bytes") != source_file.stat().st_size):
            raise RuntimeError("fake Release manifest verification failed")
        restored = destination / source_file.name
        shutil.copy2(source_file, restored)
        return (restored, manifest) if return_manifest else restored

    monkeypatch.setattr(backend, "partition_release_exists", fake_exists)
    monkeypatch.setattr(backend, "upload_release_partition", fake_upload)
    monkeypatch.setattr(backend, "download_release_partition", fake_download)

    callbacks = build_partitioned_import_callbacks(
        db, "region-1", "Metallianoru/scripts",
        tmp_path / "partitions-first", tmp_path / "remote-verify",
    )
    with pytest.raises(RuntimeError, match="after remote partition publication"):
        publish_partitioned_import(source, "WORDSTAT-ADOPT-001", **callbacks)
    original_partition = next((remote_root / "WORDSTAT-ADOPT-001").glob("*.sqlite"))
    original_bytes = original_partition.read_bytes()
    with sqlite3.connect(original_partition) as partition_db:
        original_provenance = partition_db.execute(
            "SELECT collected_at, source_file FROM keyword_observations"
        ).fetchone()

    # Simulate restore of the last committed central snapshot, which predates
    # this import, while the immutable per-run Release remains available.
    shutil.copy2(before_import, db)
    retry_callbacks = build_partitioned_import_callbacks(
        db, "region-1", "Metallianoru/scripts",
        tmp_path / "partitions-retry", tmp_path / "remote-verify-retry",
    )
    result = publish_partitioned_import(
        source, "WORDSTAT-ADOPT-001", **retry_callbacks,
    )

    adopted_partition = tmp_path / "partitions-retry" / original_partition.name
    assert adopted_partition.read_bytes() == original_bytes
    assert result["status"] == "succeeded"
    assert result["remote_manifest"]["schema_version"] == 2
    assert result["remote_manifest"]["source_sha256"] == backend._sha256(source)
    assert upload_calls["count"] == 2
    with connect(db) as connection:
        run = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id='WORDSTAT-ADOPT-001'"
        ).fetchone()
        observation = connection.execute(
            "SELECT collected_at, source_file FROM keyword_observations WHERE run_id='WORDSTAT-ADOPT-001'"
        ).fetchone()
    assert run["status"] == "succeeded"
    assert tuple(observation) == tuple(original_provenance)

def test_published_empty_partition_is_not_auto_adopted(tmp_path):
    source = _csv(tmp_path / "empty.csv", "")
    db = tmp_path / "registry.sqlite"
    prepared = prepare_registry_import(
        source, db, "region-1", "WORDSTAT-EMPTY-ADOPT-001", allow_empty=True,
    )
    partition_dir = tmp_path / "partitions"
    metadata = export_run_partition(db, partition_dir, prepared["run_id"])
    with pytest.raises(RuntimeError, match="empty partition"):
        backend.adopt_published_partition(
            source, db, "region-1", prepared["run_id"],
            partition_dir / metadata["file"],
        )

def test_snapshot_rollback_rejects_release_bound_to_different_csv_before_registry_write(
    tmp_path, monkeypatch,
):
    source = _csv(tmp_path / "durable-result.csv", "стол;стол металлический;1250\n")
    db = tmp_path / "registry.sqlite"
    remote_partition = tmp_path / "published.sqlite"
    remote_partition.write_bytes(b"not reached because source digest must fail first")
    monkeypatch.setattr(backend, "partition_release_exists", lambda *args, **kwargs: True)
    monkeypatch.setattr(
        backend, "download_release_partition",
        lambda *args, **kwargs: (
            remote_partition,
            {
                "schema_version": 2,
                "run_id": "WORDSTAT-CSV-MISMATCH",
                "source_sha256": "0" * 64,
            },
        ),
    )
    callbacks = build_partitioned_import_callbacks(
        db, "region-1", "Metallianoru/scripts",
        tmp_path / "partitions", tmp_path / "remote-verify",
    )
    with pytest.raises(RuntimeError, match="not cryptographically bound"):
        callbacks["prepare_registry"](
            source, "WORDSTAT-CSV-MISMATCH", backend._sha256(source),
        )
    assert not db.exists()

def test_catalog_callbacks_reject_foreign_source_manifest_before_registration(tmp_path, monkeypatch):
    import hashlib

    source = _csv(
        tmp_path / "source.csv",
        "стол;стол металлический;1250\\n",
    )
    db = tmp_path / "registry.sqlite"
    monkeypatch.setattr(backend, "partition_release_exists", lambda *args, **kwargs: False)
    callbacks = build_partitioned_import_callbacks(
        db, "region-1", "Metallianoru/scripts",
        tmp_path / "partitions", tmp_path / "remote-verify",
    )
    run_id = "WORDSTAT-D11-FOREIGN-MANIFEST"
    source_digest = hashlib.sha256(source.read_bytes()).hexdigest()
    callbacks["prepare_registry"](source, run_id, source_digest)
    exported = callbacks["export_partition"](run_id)
    entry = {
        key: exported[key]
        for key in ("run_id", "file", "rows", "sha256", "schema_version")
    }
    foreign_manifest = {
        "schema_version": 2,
        "run_id": run_id,
        "file": entry["file"],
        "size_bytes": Path(exported["path"]).stat().st_size,
        "sha256": entry["sha256"],
        "source_sha256": "0" * 64,
    }

    with pytest.raises(RuntimeError, match="source_sha256"):
        callbacks["register_catalog"](run_id, entry, foreign_manifest)

    with connect(db) as connection:
        catalog_count = connection.execute(
            "SELECT COUNT(*) FROM observation_partitions WHERE run_id=?",
            (run_id,),
        ).fetchone()[0]
    assert catalog_count == 0


def test_catalog_callbacks_reject_foreign_partition_identity(tmp_path, monkeypatch):
    import hashlib

    source = _csv(
        tmp_path / "source.csv",
        "стол;стол металлический;1250\\n",
    )
    db = tmp_path / "registry.sqlite"
    monkeypatch.setattr(backend, "partition_release_exists", lambda *args, **kwargs: False)
    callbacks = build_partitioned_import_callbacks(
        db, "region-1", "Metallianoru/scripts",
        tmp_path / "partitions", tmp_path / "remote-verify",
    )
    run_id = "WORDSTAT-D11-FOREIGN-PARTITION"
    source_digest = hashlib.sha256(source.read_bytes()).hexdigest()
    callbacks["prepare_registry"](source, run_id, source_digest)
    exported = callbacks["export_partition"](run_id)
    entry = {
        key: exported[key]
        for key in ("run_id", "file", "rows", "sha256", "schema_version")
    }
    manifest = {
        "schema_version": 2,
        "run_id": run_id,
        "file": "foreign-partition.sqlite",
        "size_bytes": Path(exported["path"]).stat().st_size,
        "sha256": entry["sha256"],
        "source_sha256": source_digest,
    }

    with pytest.raises(RuntimeError, match="file"):
        callbacks["verify_catalog"](run_id, entry, manifest)

def test_catalog_registration_rejects_unmanifested_sidecar_before_write(tmp_path):
    db, source, prepared = _prepare(tmp_path, "WORDSTAT-D12-SIDECAR")
    metadata = export_run_partition(db, tmp_path / "partitions", prepared["run_id"])
    partition_dir = tmp_path / "partitions"
    sidecar = partition_dir / (metadata["file"] + "-wal")
    sidecar.write_bytes(b"unexpected sqlite sidecar")

    with pytest.raises(RuntimeError, match="inventory mismatch"):
        register_exported_partition(
            db, partition_metadata=metadata,
            partition_path=partition_dir / metadata["file"],
            storage_locator="gh://Metallianoru/scripts/releases/tag/wordstat-D12",
        )

    with connect(db) as connection:
        count = connection.execute(
            "SELECT COUNT(*) FROM observation_partitions WHERE run_id=?",
            (prepared["run_id"],),
        ).fetchone()[0]
    assert count == 0


def test_catalog_registration_rejects_symlinked_partition(tmp_path):
    db, source, prepared = _prepare(tmp_path, "WORDSTAT-D12-SYMLINK")
    metadata = export_run_partition(db, tmp_path / "partitions", prepared["run_id"])
    partition_dir = tmp_path / "partitions"
    partition = partition_dir / metadata["file"]
    real_file = partition_dir / "actual.sqlite"
    partition.rename(real_file)
    partition.symlink_to(real_file.name)

    with pytest.raises(RuntimeError, match="missing or unsafe"):
        register_exported_partition(
            db, partition_metadata=metadata, partition_path=partition,
            storage_locator="gh://Metallianoru/scripts/releases/tag/wordstat-D12",
        )


def test_catalog_registration_rejects_symlinked_manifest(tmp_path):
    db, source, prepared = _prepare(tmp_path, "WORDSTAT-D12-MANIFEST")
    metadata = export_run_partition(db, tmp_path / "partitions", prepared["run_id"])
    partition_dir = tmp_path / "partitions"
    manifest = partition_dir / "manifest.json"
    real_manifest = partition_dir / "manifest.real.json"
    manifest.rename(real_manifest)
    manifest.symlink_to(real_manifest.name)

    with pytest.raises(RuntimeError, match="manifest is missing or unsafe"):
        register_exported_partition(
            db, partition_metadata=metadata,
            partition_path=partition_dir / metadata["file"],
            storage_locator="gh://Metallianoru/scripts/releases/tag/wordstat-D12",
        )


def test_finalizer_rejects_unmanifested_file_after_catalog_verification(tmp_path):
    db, source, prepared = _prepare(tmp_path, "WORDSTAT-D12-FINALIZE")
    metadata, locator, _ = _export_and_register(
        db, source, tmp_path, prepared["run_id"],
    )
    (tmp_path / "partitions" / "unexpected.tmp").write_text("foreign", encoding="utf-8")

    with pytest.raises(RuntimeError, match="inventory mismatch"):
        finalize_registry_import(
            db, run_id=prepared["run_id"],
            source_sha256=prepared["source_sha256"],
            partition_metadata=metadata, storage_locator=locator,
            partition_path=tmp_path / "partitions" / metadata["file"],
        )

    with connect(db) as connection:
        status = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id=?",
            (prepared["run_id"],),
        ).fetchone()[0]
    assert status == "running"



def test_finalizer_holds_shared_partition_lock_through_registry_commit(tmp_path, monkeypatch):
    import sqlite3

    db, _source, prepared = _prepare(tmp_path, "WORDSTAT-D13-LOCK")
    metadata, locator, _verified = _export_and_register(
        db, tmp_path / "source.csv", tmp_path, prepared["run_id"],
    )
    partition_dir = tmp_path / "partitions"
    original_verify = backend._verify_local_partition_inventory
    lock_checks = []

    def verify_while_lock_is_held(*args, **kwargs):
        lock = sqlite3.connect(
            partition_dir / ".partition-manifest.lock.sqlite", timeout=0,
        )
        try:
            try:
                lock.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                lock_checks.append("busy")
                assert "locked" in str(exc).lower()
            else:
                lock.rollback()
                lock_checks.append("unexpectedly-acquired")
        finally:
            lock.close()
        return original_verify(*args, **kwargs)

    monkeypatch.setattr(backend, "_verify_local_partition_inventory", verify_while_lock_is_held)
    result = finalize_registry_import(
        db, run_id=prepared["run_id"], source_sha256=prepared["source_sha256"],
        partition_metadata=metadata, storage_locator=locator,
        partition_path=partition_dir / metadata["file"],
    )
    assert result["status"] == "succeeded"
    assert lock_checks == ["busy"]
    with connect(db) as connection:
        status = connection.execute(
            "SELECT status FROM pipeline_runs WHERE run_id=?", (prepared["run_id"],)
        ).fetchone()[0]
    assert status == "succeeded"
