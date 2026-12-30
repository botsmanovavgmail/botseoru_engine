from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.storage.github_release_store import (
    download_partition,
    upload_partition,
    _tag,
)


class FakeGh:
    def __init__(self) -> None:
        self.releases: dict[str, dict[str, bytes]] = {}
        self.release_created_at: dict[str, str] = {}
        self.release_drafts: dict[str, bool] = {}
        self.release_ids: dict[str, int] = {}
        self.tag_objects: dict[str, dict[str, str]] = {}
        self._release_counter = 0

    def __call__(self, args, check, capture_output, text=True):
        command = args[1]
        if command == "api":
            endpoint = args[-1]
            if "Accept: application/octet-stream" in args:
                asset_id = int(endpoint.rsplit("/", 1)[1])
                for tag, assets in self.releases.items():
                    ordered = sorted(assets.items())
                    for index, (name, payload) in enumerate(ordered):
                        if self.release_ids[tag] * 100000 + index + 1 == asset_id:
                            return subprocess.CompletedProcess(args, 0, payload, b"")
                raise subprocess.CalledProcessError(1, args, stderr=b"asset not found")
            if "/releases?" in endpoint:
                releases = [
                    {
                        "id": self.release_ids[tag],
                        "tag_name": tag,
                        "created_at": self.release_created_at[tag],
                        "draft": self.release_drafts[tag],
                        "prerelease": False,
                        "assets": [
                            {
                                "id": self.release_ids[tag] * 100000 + index + 1,
                                "name": name,
                                "size": len(payload),
                                "state": "uploaded",
                                "digest": "sha256:" + hashlib.sha256(payload).hexdigest(),
                                "updated_at": self.release_created_at[tag],
                            }
                            for index, (name, payload) in enumerate(
                                sorted(self.releases[tag].items())
                            )
                        ],
                    }
                    for tag in self.releases
                ]
                return subprocess.CompletedProcess(args, 0, json.dumps([releases]), "")
            if "/releases/tags/" in endpoint:
                tag = endpoint.split("/releases/tags/", 1)[1]
                if tag not in self.releases:
                    raise subprocess.CalledProcessError(1, args, stderr="release not found")
                payload = {"id": self.release_ids[tag], "tag_name": tag}
                return subprocess.CompletedProcess(args, 0, json.dumps(payload), "")
            if "/git/ref/tags/" in endpoint:
                tag = endpoint.split("/git/ref/tags/", 1)[1]
                if tag not in self.tag_objects:
                    raise subprocess.CalledProcessError(1, args, stderr="reference not found")
                payload = {"ref": f"refs/tags/{tag}", "object": self.tag_objects[tag]}
                return subprocess.CompletedProcess(args, 0, json.dumps(payload), "")
            tags = [
                {
                    "ref": f"refs/tags/{tag}",
                    "object": self.tag_objects[tag],
                }
                for tag in self.releases
                if tag in self.tag_objects
            ]
            return subprocess.CompletedProcess(args, 0, json.dumps([tags]), "")
        if command == "release" and args[2] == "list":
            releases = [
                {
                    "tagName": tag,
                    "createdAt": self.release_created_at[tag],
                    "isDraft": False,
                    "isPrerelease": False,
                }
                for tag in self.releases
            ]
            return subprocess.CompletedProcess(args, 0, json.dumps(releases), "")
        if command == "release" and args[2] == "view":
            tag = args[3]
            if tag not in self.releases:
                raise subprocess.CalledProcessError(1, args, stderr="release not found")
            assets = [{"name": name} for name in self.releases[tag]]
            return subprocess.CompletedProcess(
                args, 0, json.dumps({
                    "assets": assets,
                    "isDraft": self.release_drafts.get(tag, False),
                    "isPrerelease": False,
                }), ""
            )
        if command == "release" and args[2] == "create":
            self.releases[args[3]] = {}
            self.release_drafts[args[3]] = "--draft" in args
            self._release_counter += 1
            self.release_ids[args[3]] = self._release_counter
            self.tag_objects[args[3]] = {
                "sha": f"{self._release_counter:040x}", "type": "commit"
            }
            self.release_created_at[args[3]] = f"2026-01-01T00:00:{self._release_counter:02d}Z"
            return subprocess.CompletedProcess(args, 0, "", "")
        if command == "release" and args[2] == "upload":
            tag = args[3]
            stop = args.index("--repo") if "--repo" in args else len(args)
            for filename in args[4:stop]:
                path = Path(filename)
                self.releases[tag][path.name] = path.read_bytes()
            return subprocess.CompletedProcess(args, 0, "", "")
        if command == "release" and args[2] == "edit":
            tag = args[3]
            if "--draft=false" in args:
                self.release_drafts[tag] = False
            return subprocess.CompletedProcess(args, 0, "", "")
        if command == "release" and args[2] == "download":
            tag = args[3]
            directory = Path(args[args.index("--dir") + 1])
            directory.mkdir(parents=True, exist_ok=True)
            patterns = []
            for index, value in enumerate(args):
                if value == "--pattern":
                    patterns.append(args[index + 1])
            for name, payload in self.releases[tag].items():
                if not patterns or name in patterns:
                    (directory / name).write_bytes(payload)
            return subprocess.CompletedProcess(args, 0, "", "")
        raise AssertionError(f"Unexpected gh command: {args}")


class GithubReleaseStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.partition = self.root / "wordstat-run-A.sqlite"
        self.partition.write_bytes(b"valid sqlite fixture bytes")
        self.gh = FakeGh()

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_run_id_is_safe_and_tagged(self) -> None:
        self.assertEqual(_tag("WORDSTAT-123"), "wordstat-WORDSTAT-123")
        with self.assertRaises(ValueError):
            _tag("../unexpected")

    def test_upload_creates_release_with_partition_and_manifest(self) -> None:
        result = upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        assets = self.gh.releases["wordstat-run-A"]
        self.assertEqual(set(assets), {self.partition.name, f"{self.partition.name}.manifest.json"})
        metadata = json.loads(assets[f"{self.partition.name}.manifest.json"])
        self.assertEqual(metadata["sha256"], hashlib.sha256(self.partition.read_bytes()).hexdigest())
        self.assertEqual(result["run_id"], "run-A")

    def test_upload_rejects_existing_draft_release(self) -> None:
        self.gh.releases["wordstat-run-A"] = {}
        self.gh.release_drafts["wordstat-run-A"] = True
        with self.assertRaisesRegex(RuntimeError, "Draft/Prerelease"):
            upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)

    def test_download_rejects_existing_prerelease(self) -> None:
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        self.gh.release_prereleases = {"wordstat-run-A": True}
        original = self.gh.__call__
        def prerelease_view(args, check, capture_output, text):
            result = original(args, check, capture_output, text)
            if args[1:3] == ["release", "view"]:
                payload = json.loads(result.stdout)
                payload["isPrerelease"] = True
                return subprocess.CompletedProcess(args, 0, json.dumps(payload), "")
            return result
        with self.assertRaisesRegex(RuntimeError, "Draft/Prerelease"):
            download_partition(
                "Metallianoru/scripts", "run-A", self.root / "restore", prerelease_view
            )

    def test_identical_upload_is_idempotent_but_different_payload_fails(self) -> None:
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        again = upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        self.assertEqual(again["sha256"], hashlib.sha256(self.partition.read_bytes()).hexdigest())
        self.partition.write_bytes(b"different bytes")
        with self.assertRaisesRegex(RuntimeError, "different partition data"):
            upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)

    def test_upload_reads_back_and_rejects_remote_corruption(self) -> None:
        def corrupt_after_upload(args, check, capture_output, text):
            result = self.gh(args, check, capture_output, text)
            if args[1:3] == ["release", "upload"]:
                self.gh.releases["wordstat-run-A"][self.partition.name] += b"tampered"
            return result

        with self.assertRaisesRegex(RuntimeError, "read-back verification"):
            upload_partition("Metallianoru/scripts", "run-A", self.partition, corrupt_after_upload)

    def test_upload_rejects_mixed_inventory_from_concurrent_publisher(self):
        def inject_competing_pair(args, check, capture_output, text):
            result = self.gh(args, check, capture_output, text)
            if args[1:3] == ["release", "upload"]:
                assets = self.gh.releases["wordstat-run-A"]
                assets["other-run.sqlite"] = b"other partition"
                assets["other-run.sqlite.manifest.json"] = b"{}"
            return result

        with self.assertRaisesRegex(RuntimeError, "inventory changed during partition upload"):
            upload_partition(
                "Metallianoru/scripts", "run-A", self.partition, inject_competing_pair
            )

    def test_partial_upload_is_resumed_after_runner_stops_between_assets(self):
        crashed = {"done": False}

        def crash_after_first_asset(args, check, capture_output, text):
            result = self.gh(args, check, capture_output, text)
            if args[1:3] == ["release", "upload"] and not crashed["done"]:
                crashed["done"] = True
                raise subprocess.CalledProcessError(1, args, stderr="simulated runner stop")
            return result

        with self.assertRaises(subprocess.CalledProcessError):
            upload_partition("Metallianoru/scripts", "run-A", self.partition, crash_after_first_asset)
        self.assertEqual(len(self.gh.releases["wordstat-run-A"]), 1)

        result = upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        self.assertEqual(result["run_id"], "run-A")
        self.assertEqual(
            set(self.gh.releases["wordstat-run-A"]),
            {self.partition.name, f"{self.partition.name}.manifest.json"},
        )

    def test_download_verifies_and_restores_partition(self) -> None:
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        restored = download_partition("Metallianoru/scripts", "run-A", self.root / "restore", self.gh)
        self.assertEqual(restored.read_bytes(), self.partition.read_bytes())

    def test_download_stages_and_cleans_up_when_atomic_publish_is_interrupted(self) -> None:
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        destination = self.root / "atomic-restore"
        destination.mkdir()
        with patch(
            "scripts.storage.github_release_store.os.replace",
            side_effect=OSError("simulated crash before atomic publish"),
        ):
            with self.assertRaisesRegex(OSError, "simulated crash"):
                download_partition("Metallianoru/scripts", "run-A", destination, self.gh)
        self.assertFalse((destination / self.partition.name).exists())
        self.assertEqual(list(destination.iterdir()), [])

        restored = download_partition("Metallianoru/scripts", "run-A", destination, self.gh)
        self.assertEqual(restored.read_bytes(), self.partition.read_bytes())

    def test_download_rejects_corrupted_release_asset(self) -> None:
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        self.gh.releases["wordstat-run-A"][self.partition.name] += b"corruption"
        with self.assertRaisesRegex(RuntimeError, "SHA-256 verification"):
            download_partition("Metallianoru/scripts", "run-A", self.root / "restore", self.gh)

    def test_upload_rejects_unexpected_existing_release_asset(self) -> None:
        self.gh.releases["wordstat-run-A"] = {"unexpected.bin": b"unexpected"}
        with self.assertRaisesRegex(RuntimeError, "unexpected partition asset set"):
            upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)

    def test_download_rejects_unexpected_release_asset(self) -> None:
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        self.gh.releases["wordstat-run-A"]["unexpected.bin"] = b"unexpected"
        with self.assertRaisesRegex(RuntimeError, "exactly one partition file"):
            download_partition("Metallianoru/scripts", "run-A", self.root / "restore", self.gh)

    def test_download_allows_additional_assets_only_when_explicit(self) -> None:
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        self.gh.releases["wordstat-run-A"]["request-00000001.json"] = b"ledger event"
        self.gh.releases["wordstat-run-A"]["ledger-checkpoint-00000001.json"] = b"checkpoint"
        with self.assertRaisesRegex(RuntimeError, "exactly one partition file"):
            download_partition("Metallianoru/scripts", "run-A", self.root / "strict", self.gh)
        restored = download_partition(
            "Metallianoru/scripts", "run-A", self.root / "permissive", self.gh,
            allow_additional_assets=True,
        )
        self.assertEqual(restored.read_bytes(), self.partition.read_bytes())


    def test_download_rejects_path_traversal_manifest_filename(self):
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        manifest_name = f"{self.partition.name}.manifest.json"
        metadata = json.loads(self.gh.releases["wordstat-run-A"][manifest_name])
        metadata["file"] = ".."
        self.gh.releases["wordstat-run-A"][manifest_name] = json.dumps(metadata).encode()
        with self.assertRaisesRegex(RuntimeError, "Invalid partition release manifest"):
            download_partition("Metallianoru/scripts", "run-A", self.root / "restore", self.gh)

    def test_download_rejects_incomplete_download_inventory(self):
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        def omit_manifest(args, check, capture_output, text):
            if args[1:3] == ["release", "download"]:
                tag = args[3]
                directory = Path(args[args.index("--dir") + 1])
                directory.mkdir(parents=True, exist_ok=True)
                (directory / self.partition.name).write_bytes(
                    self.gh.releases[tag][self.partition.name]
                )
                return subprocess.CompletedProcess(args, 0, "", "")
            return self.gh(args, check, capture_output, text)
        with self.assertRaisesRegex(RuntimeError, "selection is incomplete"):
            download_partition(
                "Metallianoru/scripts", "run-A", self.root / "restore", omit_manifest
            )

    def test_download_rejects_inventory_change_during_restore(self):
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        downloads = {"count": 0}
        def race_after_download(args, check, capture_output, text):
            result = self.gh(args, check, capture_output, text)
            if args[1:3] == ["release", "download"]:
                downloads["count"] += 1
                if downloads["count"] == 1:
                    self.gh.releases["wordstat-run-A"]["late-extra.bin"] = b"late"
            return result
        with self.assertRaisesRegex(RuntimeError, "inventory changed"):
            download_partition(
                "Metallianoru/scripts", "run-A", self.root / "restore", race_after_download
            )

    def test_download_rejects_windows_path_separator_in_manifest_filename(self):
        upload_partition("Metallianoru/scripts", "run-A", self.partition, self.gh)
        manifest_name = f"{self.partition.name}.manifest.json"
        metadata = json.loads(self.gh.releases["wordstat-run-A"][manifest_name])
        metadata["file"] = r"..\\outside.sqlite"
        self.gh.releases["wordstat-run-A"][manifest_name] = json.dumps(metadata).encode()
        with self.assertRaisesRegex(RuntimeError, "Invalid partition release manifest"):
            download_partition("Metallianoru/scripts", "run-A", self.root / "restore", self.gh)

if __name__ == "__main__":
    unittest.main()

    def test_source_bound_manifest_round_trips_exact_csv_digest(self):
        source_digest = hashlib.sha256(b"durable Wordstat CSV").hexdigest()
        result = upload_partition(
            "Metallianoru/scripts", "run-A", self.partition, self.gh,
            source_sha256=source_digest,
        )
        manifest_name = f"{self.partition.name}.manifest.json"
        manifest = json.loads(self.gh.releases["wordstat-run-A"][manifest_name])
        self.assertEqual(manifest["schema_version"], 2)
        self.assertEqual(manifest["source_sha256"], source_digest)
        self.assertEqual(result["source_sha256"], source_digest)

        restored, restored_manifest = download_partition(
            "Metallianoru/scripts", "run-A", self.root / "source-bound-restore",
            self.gh, return_manifest=True,
        )
        self.assertEqual(restored.read_bytes(), self.partition.read_bytes())
        self.assertEqual(restored_manifest["source_sha256"], source_digest)

    def test_source_bound_manifest_rejects_different_csv_on_retry(self):
        first_digest = hashlib.sha256(b"first CSV").hexdigest()
        second_digest = hashlib.sha256(b"second CSV").hexdigest()
        upload_partition(
            "Metallianoru/scripts", "run-A", self.partition, self.gh,
            source_sha256=first_digest,
        )
        with self.assertRaisesRegex(RuntimeError, "different partition data"):
            upload_partition(
                "Metallianoru/scripts", "run-A", self.partition, self.gh,
                source_sha256=second_digest,
            )

    def test_source_bound_manifest_rejects_malformed_digest(self):
        with self.assertRaisesRegex(ValueError, "source_sha256"):
            upload_partition(
                "Metallianoru/scripts", "run-A", self.partition, self.gh,
                source_sha256="not-a-sha256",
            )
