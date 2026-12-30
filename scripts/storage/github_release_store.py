"""Durable, append-only-by-policy Wordstat partition storage in GitHub Releases.

Requires GitHub CLI (gh) authenticated with contents:write for upload and
contents:read for download. A release is created per run ID. Existing assets
are never overwritten: an identical upload is treated as idempotent, while a
different payload under the same run ID fails closed.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import stat
import tempfile
from pathlib import Path

from common.config import canonical_region_id
from typing import Callable

_RUN_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")


def _run(args: list[str], runner: Callable = subprocess.run) -> str:
    result = runner(args, check=True, capture_output=True, text=True)
    return result.stdout.strip()


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _tag(run_id: str) -> str:
    if not _RUN_ID.fullmatch(run_id):
        raise ValueError("run_id contains unsupported characters")
    return f"wordstat-{run_id}"


def download_release_asset_by_id(
    repo: str, asset_id: int, destination: str | Path, runner: Callable = subprocess.run,
    *, expected_name: str, expected_size: int, expected_digest: str | None = None,
) -> Path:
    """Download one exact GitHub Release asset ID and verify its metadata/bytes.

    The destination filename is chosen from the already-verified inventory;
    the GitHub API request is addressed by immutable numeric asset ID, never
    by a potentially replaced filename.
    """
    if not isinstance(repo, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo):
        raise ValueError("repo must be an owner/name repository")
    if type(asset_id) is not int or asset_id <= 0:
        raise ValueError("asset_id must be a positive integer")
    if not isinstance(expected_name, str) or not expected_name or Path(expected_name).name != expected_name:
        raise ValueError("expected_name must be a plain filename")
    if type(expected_size) is not int or expected_size < 0:
        raise ValueError("expected_size must be a non-negative integer")
    if expected_digest is not None and (
        not isinstance(expected_digest, str)
        or re.fullmatch(r"sha256:[0-9a-f]{64}", expected_digest) is None
    ):
        raise ValueError("expected_digest must be a GitHub SHA-256 asset digest")
    target = Path(destination)
    if target.name != expected_name:
        raise ValueError("destination filename must match the inspected Release asset name")
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists() or target.is_symlink():
        raise RuntimeError("Refusing to overwrite an existing Release asset download target")
    result = runner(
        [
            "gh", "api", "--method", "GET",
            "--header", "Accept: application/octet-stream",
            f"repos/{repo}/releases/assets/{asset_id}",
        ],
        check=True, capture_output=True,
    )
    payload = result.stdout
    if not isinstance(payload, bytes):
        raise RuntimeError("GitHub asset-ID download did not return raw bytes")
    descriptor = os.open(
        target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
        0o600,
    )
    created_stat = os.fstat(descriptor)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        target_stat = target.lstat()
        if (
            not stat.S_ISREG(target_stat.st_mode)
            or (target_stat.st_dev, target_stat.st_ino)
            != (created_stat.st_dev, created_stat.st_ino)
        ):
            raise RuntimeError("GitHub asset-ID download target was replaced during verification")
        if target_stat.st_size != expected_size:
            raise RuntimeError("GitHub asset-ID download size differs from inspected inventory")
        digest = _sha256(target)
        final_stat = target.lstat()
        if (
            not stat.S_ISREG(final_stat.st_mode)
            or (final_stat.st_dev, final_stat.st_ino)
            != (created_stat.st_dev, created_stat.st_ino)
        ):
            raise RuntimeError("GitHub asset-ID download target changed during digest verification")
        if expected_digest is not None and f"sha256:{digest}" != expected_digest:
            raise RuntimeError("GitHub asset-ID download digest differs from inspected inventory")
        return target
    except Exception:
        # Remove only the inode created above. If another actor replaced the
        # pathname, leave that unrelated entry untouched.
        try:
            current_stat = target.lstat()
            if (
                stat.S_ISREG(current_stat.st_mode)
                and (current_stat.st_dev, current_stat.st_ino)
                == (created_stat.st_dev, created_stat.st_ino)
            ):
                target.unlink()
        except FileNotFoundError:
            pass
        raise


def _asset_names(repo: str, tag: str, runner: Callable) -> set[str] | None:
    try:
        raw = _run(
            ["gh", "release", "view", tag, "--repo", repo,
             "--json", "assets,isDraft,isPrerelease"],
            runner,
        )
    except subprocess.CalledProcessError as exc:
        # gh uses a non-zero exit status when the release does not exist.
        # Only the gh-specific missing-release response is treated as absence.
        # Generic 404/permission/network errors must propagate: otherwise a
        # recovery worker could mistake an inaccessible asset for missing data
        # and issue the same paid API request again.
        if (exc.stderr or "").strip().lower() == "release not found":
            return None
        raise
    payload = json.loads(raw)
    if (not isinstance(payload, dict) or not isinstance(payload.get("assets"), list)
            or type(payload.get("isDraft")) is not bool
            or type(payload.get("isPrerelease")) is not bool):
        raise RuntimeError("GitHub returned an invalid Release asset inventory or publication state")
    if payload["isDraft"] or payload["isPrerelease"]:
        raise RuntimeError(f"Refusing to use unpublished Draft/Prerelease Release: {tag}")
    names = []
    for asset in payload["assets"]:
        if not isinstance(asset, dict) or not isinstance(asset.get("name"), str) or not asset["name"]:
            raise RuntimeError("GitHub returned an invalid Release asset entry")
        names.append(asset["name"])
    if len(names) != len(set(names)):
        raise RuntimeError("GitHub returned duplicate Release asset names")
    return set(names)



def partition_release_exists(repo: str, run_id: str,
                             runner: Callable = subprocess.run) -> bool:
    """Return whether the published run Release exists; propagate access errors."""
    return _asset_names(repo, _tag(run_id), runner) is not None


def upload_partition(repo: str, run_id: str, partition_file: str | Path,
                     runner: Callable = subprocess.run, *,
                     allowed_additional_assets: set[str] | None = None,
                     source_sha256: str | None = None,
                     provenance: dict | None = None) -> dict:
    """Upload a partition and checksum manifest; safe to retry unchanged.

    Release manifest v1 is legacy, v2 binds only the source digest, and v3
    carries the complete durable import provenance envelope.
    """
    source = Path(partition_file)
    if not source.is_file() or source.stat().st_size == 0:
        raise ValueError("partition_file must be a non-empty existing file")
    tag = _tag(run_id)
    digest = _sha256(source)
    if source_sha256 is not None and (
        not isinstance(source_sha256, str)
        or re.fullmatch(r"[0-9a-f]{64}", source_sha256) is None
    ):
        raise ValueError("source_sha256 must be a lowercase 64-character SHA-256 digest")
    if provenance is not None:
        if source_sha256 is None or not isinstance(provenance, dict):
            raise ValueError("complete provenance requires source_sha256 and a mapping")
        required = {"rows", "region_id", "collected_at", "source_file", "skipped_rows"}
        if set(provenance) != required:
            raise ValueError("provenance must contain exactly rows, region_id, collected_at, source_file, skipped_rows")
        region_id = provenance["region_id"]
        collected_at = provenance["collected_at"]
        source_file = provenance["source_file"]
        rows = provenance["rows"]
        skipped_rows = provenance["skipped_rows"]
        if isinstance(rows, bool) or not isinstance(rows, int) or rows < 0:
            raise ValueError("provenance rows must be a non-negative integer")
        if (not isinstance(region_id, str) or not region_id.strip()
                or canonical_region_id(region_id) != region_id):
            raise ValueError("provenance region_id must be canonical")
        if not isinstance(collected_at, str) or not collected_at.strip():
            raise ValueError("provenance collected_at must be a non-empty string")
        if not isinstance(source_file, str) or not source_file.strip():
            raise ValueError("provenance source_file must be a non-empty string")
        if isinstance(skipped_rows, bool) or not isinstance(skipped_rows, int) or skipped_rows < 0:
            raise ValueError("provenance skipped_rows must be a non-negative integer")
        manifest_version = 3
    else:
        manifest_version = 2 if source_sha256 is not None else 1
    manifest = {
        "schema_version": manifest_version,
        "run_id": run_id,
        "file": source.name,
        "size_bytes": source.stat().st_size,
        "sha256": digest,
    }
    if source_sha256 is not None:
        manifest["source_sha256"] = source_sha256
    if provenance is not None:
        manifest.update(provenance)

    with tempfile.TemporaryDirectory(prefix="wordstat-release-") as temp_dir:
        temp = Path(temp_dir)
        manifest_path = temp / f"{source.name}.manifest.json"
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        names = _asset_names(repo, tag, runner)
        if names is None:
            _run([
                "gh", "release", "create", tag, "--repo", repo,
                "--title", f"Wordstat partition {run_id}",
                "--notes", "Immutable Wordstat collection partition. Do not edit assets.",
            ], runner)
            names = set()

        expected_names = {source.name, manifest_path.name}
        allowed_names = expected_names | (allowed_additional_assets or set())
        if not names.issubset(allowed_names):
            raise RuntimeError("Release contains an unexpected partition asset set")

        # A runner may stop after only one of the two assets was uploaded.
        # Verify every existing asset before resuming; never overwrite it.
        if names:
            existing_dir = temp / "existing"
            existing_dir.mkdir()
            for name in sorted(names & expected_names):
                _run([
                    "gh", "release", "download", tag, "--repo", repo,
                    "--pattern", name, "--dir", str(existing_dir),
                ], runner)
                existing = existing_dir / name
                if not existing.is_file():
                    raise RuntimeError("Existing release asset could not be read back")
                expected_path = source if name == source.name else manifest_path
                if (_sha256(existing) != _sha256(expected_path)
                        or existing.stat().st_size != expected_path.stat().st_size):
                    raise RuntimeError("Immutable release already contains different partition data")

        for name in sorted(expected_names - names):
            asset_path = source if name == source.name else manifest_path
            _run([
                "gh", "release", "upload", tag, str(asset_path), "--repo", repo,
            ], runner)

        # A successful CLI exit is not enough: read both assets back from GitHub.
        verify_dir = temp / "verify"
        _run([
            "gh", "release", "download", tag, "--repo", repo,
            "--pattern", source.name, "--pattern", manifest_path.name,
            "--dir", str(verify_dir),
        ], runner)
        uploaded_file = verify_dir / source.name
        uploaded_manifest = verify_dir / manifest_path.name
        if not uploaded_file.is_file() or not uploaded_manifest.is_file():
            raise RuntimeError("Uploaded release assets could not be read back")
        remote = json.loads(uploaded_manifest.read_text(encoding="utf-8"))
        if (remote != manifest or uploaded_file.stat().st_size != source.stat().st_size
                or _sha256(uploaded_file) != digest):
            raise RuntimeError("Uploaded release partition failed read-back verification")
        # A concurrent publisher may have uploaded a different filename/manifest
        # after our initial inventory read. Verify the complete Release inventory
        # before reporting success; never accept a mixed partition publication.
        final_names = _asset_names(repo, tag, runner)
        if (final_names is None or not expected_names.issubset(final_names)
                or not final_names.issubset(allowed_names)):
            raise RuntimeError("Release asset inventory changed during partition upload")
    return manifest


def download_partition(repo: str, run_id: str, destination_dir: str | Path,
                       runner: Callable = subprocess.run, *,
                       allow_additional_assets: bool = False,
                       return_manifest: bool = False,
                       expected_asset_identities: list[dict] | None = None) -> Path | tuple[Path, dict]:
    """Download a stable Release inventory and verify its manifest and bytes."""
    tag = _tag(run_id)
    destination = Path(destination_dir)
    destination.mkdir(parents=True, exist_ok=True)
    before_names = _asset_names(repo, tag, runner)
    if before_names is None:
        raise RuntimeError(f"Partition Release does not exist: {tag}")
    with tempfile.TemporaryDirectory(prefix="wordstat-restore-") as temp_dir:
        temp = Path(temp_dir)
        if expected_asset_identities is None:
            _run([
                "gh", "release", "download", tag, "--repo", repo, "--dir", temp_dir,
            ], runner)
        else:
            if not isinstance(expected_asset_identities, list) or not expected_asset_identities:
                raise RuntimeError("Pinned Release asset identity list is empty or malformed")
            pinned_names = set()
            pinned_ids = set()
            for identity in expected_asset_identities:
                if not isinstance(identity, dict):
                    raise RuntimeError("Pinned Release asset identity is malformed")
                name = identity.get("name")
                asset_id = identity.get("asset_id")
                size = identity.get("size")
                digest = identity.get("digest")
                if (
                    not isinstance(name, str) or not name or Path(name).name != name
                    or type(asset_id) is not int or asset_id <= 0
                    or type(size) is not int or size < 0
                    or (digest is not None and (
                        not isinstance(digest, str)
                        or re.fullmatch(r"sha256:[0-9a-f]{64}", digest) is None
                    ))
                    or name in pinned_names or asset_id in pinned_ids
                ):
                    raise RuntimeError("Pinned Release asset identity fields are invalid or duplicated")
                pinned_names.add(name)
                pinned_ids.add(asset_id)
            for identity in expected_asset_identities:
                download_release_asset_by_id(
                    repo, identity["asset_id"], temp / identity["name"], runner,
                    expected_name=identity["name"], expected_size=identity["size"],
                    expected_digest=identity.get("digest"),
                )
        entries = list(temp.iterdir())
        if any(item.is_symlink() or not item.is_file() for item in entries):
            raise RuntimeError("Release download contains non-regular or symlinked entries")
        downloaded_names = {item.name for item in entries}
        after_names = _asset_names(repo, tag, runner)
        if after_names is None or after_names != before_names:
            raise RuntimeError("Release asset inventory changed during partition restore")
        expected_downloaded_names = (
            {item["name"] for item in expected_asset_identities}
            if expected_asset_identities is not None else before_names
        )
        if (
            not expected_downloaded_names.issubset(before_names)
            or downloaded_names != expected_downloaded_names
        ):
            raise RuntimeError("Downloaded Release asset-ID selection is incomplete or unexpected")
        manifests = list(temp.glob("*.manifest.json"))
        if len(manifests) != 1:
            raise RuntimeError("Release must contain exactly one partition manifest")
        try:
            metadata = json.loads(manifests[0].read_text(encoding="utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise RuntimeError("Invalid partition release manifest JSON") from exc
        if not isinstance(metadata, dict):
            raise RuntimeError("Invalid partition release manifest structure")
        filename = metadata.get("file", "")
        if (
            metadata.get("schema_version") not in {1, 2, 3}
            or type(metadata.get("schema_version")) is not int
            or metadata.get("run_id") != run_id
            or not isinstance(filename, str)
            or filename in {"", ".", ".."}
            or "/" in filename or chr(92) in filename
            or Path(filename).name != filename
            or manifests[0].name != f"{filename}.manifest.json"
            or not isinstance(metadata.get("size_bytes"), int)
            or isinstance(metadata.get("size_bytes"), bool)
            or metadata["size_bytes"] < 1
            or not isinstance(metadata.get("sha256"), str)
            or re.fullmatch(r"[0-9a-f]{64}", metadata["sha256"]) is None
            or (metadata["schema_version"] in {2, 3} and (
                not isinstance(metadata.get("source_sha256"), str)
                or re.fullmatch(r"[0-9a-f]{64}", metadata["source_sha256"]) is None
            ))
            or (metadata["schema_version"] == 1 and "source_sha256" in metadata)
            or (metadata["schema_version"] == 2 and any(
                key in metadata for key in ("region_id", "collected_at", "source_file", "skipped_rows")
            ))
            or (metadata["schema_version"] == 3 and (
                isinstance(metadata.get("rows"), bool)
                or not isinstance(metadata.get("rows"), int)
                or metadata["rows"] < 0
                or not isinstance(metadata.get("region_id"), str)
                or not metadata["region_id"].strip()
                or canonical_region_id(metadata["region_id"]) != metadata["region_id"]
                or not isinstance(metadata.get("collected_at"), str)
                or not metadata["collected_at"].strip()
                or not isinstance(metadata.get("source_file"), str)
                or not metadata["source_file"].strip()
                or isinstance(metadata.get("skipped_rows"), bool)
                or not isinstance(metadata.get("skipped_rows"), int)
                or metadata["skipped_rows"] < 0
                or (metadata["rows"] == 0 and metadata["skipped_rows"] != 0)
            ))
        ):
            raise RuntimeError("Invalid partition release manifest")
        source = temp / filename
        if not source.is_file() or source.is_symlink():
            raise FileNotFoundError(f"Release partition asset missing or unsafe: {filename}")
        expected_pair = {filename, manifests[0].name}
        if (
            not expected_pair.issubset(downloaded_names)
            or (not allow_additional_assets and downloaded_names != expected_pair)
        ):
            raise RuntimeError("Release must contain exactly one partition file and one manifest; unexpected assets present")
        if (
            source.stat().st_size != metadata["size_bytes"]
            or _sha256(source) != metadata["sha256"]
        ):
            raise RuntimeError("Downloaded partition failed size/SHA-256 verification")
        restored = destination / filename
        if restored.is_symlink():
            raise RuntimeError(f"Refusing to use symlinked local partition: {restored}")
        if restored.exists():
            if not restored.is_file() or _sha256(restored) != metadata["sha256"]:
                raise RuntimeError(f"Refusing to overwrite different local file: {restored}")
            return (restored, metadata) if return_manifest else restored
        # Materialize through a same-directory temporary file. A runner may
        # disappear at any instruction: until os.replace, the final path is
        # either absent or still the previous verified file, never a partial
        # download. fsync makes the completed bytes durable before publication.
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{filename}.", suffix=".restore", dir=destination
        )
        temporary = Path(temporary_name)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                with source.open("rb") as input_stream:
                    for chunk in iter(lambda: input_stream.read(1024 * 1024), b""):
                        stream.write(chunk)
                stream.flush()
                os.fsync(stream.fileno())
            if (temporary.stat().st_size != metadata["size_bytes"]
                    or _sha256(temporary) != metadata["sha256"]):
                raise RuntimeError("Locally staged partition failed size/SHA-256 verification")
            # A concurrent restore may have published the same file while this
            # copy was being prepared. Accept only the exact verified bytes.
            if restored.exists():
                if (not restored.is_file() or restored.is_symlink()
                        or restored.stat().st_size != metadata["size_bytes"]
                        or _sha256(restored) != metadata["sha256"]):
                    raise RuntimeError(f"Refusing to overwrite different local file: {restored}")
                return (restored, metadata) if return_manifest else restored
            os.replace(temporary, restored)
            directory_fd = os.open(destination, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
            if (restored.stat().st_size != metadata["size_bytes"]
                    or _sha256(restored) != metadata["sha256"]):
                raise RuntimeError("Atomically restored partition failed final verification")
            return (restored, metadata) if return_manifest else restored
        finally:
            temporary.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Manage immutable Wordstat partition releases.")
    parser.add_argument("--repo", required=True, help="GitHub repository in owner/name form")
    sub = parser.add_subparsers(dest="command", required=True)
    upload = sub.add_parser("upload")
    upload.add_argument("--run-id", required=True)
    upload.add_argument("--file", required=True)
    download = sub.add_parser("download")
    download.add_argument("--run-id", required=True)
    download.add_argument("--destination", required=True)
    args = parser.parse_args()
    if args.command == "upload":
        result = upload_partition(args.repo, args.run_id, args.file)
        print(json.dumps(result, ensure_ascii=False))
    else:
        print(download_partition(args.repo, args.run_id, args.destination))


if __name__ == "__main__":
    main()
