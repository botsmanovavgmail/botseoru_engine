from __future__ import annotations

import hashlib
import tempfile
import unittest
from pathlib import Path

from scripts.importers.partitioned_wordstat_importer import publish_partitioned_import


class PartitionedImporterCoordinatorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.csv = self.root / "source.csv"
        self.csv.write_text("query;phrase;count\nbase;result;10\n", encoding="utf-8")
        self.partition = self.root / "partition.sqlite"
        self.partition.write_bytes(b"synthetic sqlite partition bytes")
        self.partition_digest = hashlib.sha256(self.partition.read_bytes()).hexdigest()
        self.entry = {
            "run_id": "RUN-1",
            "file": self.partition.name,
            "rows": 1,
            "sha256": self.partition_digest,
            "schema_version": 1,
            "path": str(self.partition),
        }
        self.remote = {
            "run_id": "RUN-1",
            "file": self.partition.name,
            "sha256": self.partition_digest,
        }
        self.calls = []

    def tearDown(self):
        self.temp.cleanup()

    def invoke(self, **overrides):
        callbacks = {
            "prepare_registry": lambda path, run_id, digest: self.calls.append(
                ("prepare", digest)
            ),
            "export_partition": lambda run_id: (
                self.calls.append(("export", run_id)) or self.entry
            ),
            "upload_partition": lambda run_id, path: (
                self.calls.append(("upload", run_id)) or self.remote
            ),
            "verify_remote": lambda run_id, path, manifest: self.calls.append(
                ("verify_remote", run_id)
            ),
            "register_catalog": lambda run_id, entry, manifest: self.calls.append(
                ("register", run_id)
            ),
            "verify_catalog": lambda run_id, entry, manifest: self.calls.append(
                ("verify_catalog", run_id)
            ),
            "finalize_run": lambda run_id, digest, entry: self.calls.append(
                ("finalize", run_id)
            ),
        }
        callbacks.update(overrides)
        return publish_partitioned_import(self.csv, "RUN-1", **callbacks)

    def test_success_finalizes_only_after_remote_and_catalog_verification(self):
        result = self.invoke()
        self.assertEqual(result["status"], "succeeded")
        names = [item[0] for item in self.calls]
        self.assertEqual(
            names,
            ["prepare", "export", "upload", "verify_remote",
             "register", "verify_catalog", "finalize"],
        )

    def test_upload_failure_never_registers_or_finalizes_and_retry_can_finish(self):
        def fail_upload(run_id, path):
            self.calls.append(("upload", run_id))
            raise OSError("temporary upload failure")

        with self.assertRaisesRegex(OSError, "temporary upload failure"):
            self.invoke(upload_partition=fail_upload)
        self.assertNotIn("register", [item[0] for item in self.calls])
        self.assertNotIn("finalize", [item[0] for item in self.calls])

        self.calls.clear()
        self.invoke()
        self.assertEqual(self.calls[-1][0], "finalize")

    def test_remote_verification_failure_never_registers_or_finalizes(self):
        def fail_verify(run_id, path, manifest):
            self.calls.append(("verify_remote", run_id))
            raise RuntimeError("read-back mismatch")

        with self.assertRaisesRegex(RuntimeError, "read-back mismatch"):
            self.invoke(verify_remote=fail_verify)
        self.assertNotIn("register", [item[0] for item in self.calls])
        self.assertNotIn("finalize", [item[0] for item in self.calls])

    def test_crash_after_remote_upload_before_catalog_can_be_retried(self):
        def fail_register(run_id, entry, manifest):
            self.calls.append(("register", run_id))
            raise OSError("registry temporarily unavailable")

        with self.assertRaisesRegex(OSError, "registry temporarily unavailable"):
            self.invoke(register_catalog=fail_register)
        self.assertIn("verify_remote", [item[0] for item in self.calls])
        self.assertNotIn("finalize", [item[0] for item in self.calls])

        # The second attempt reuses the same partition bytes and remote assets.
        self.calls.clear()
        result = self.invoke()
        self.assertEqual(result["partition"]["sha256"], self.partition_digest)
        self.assertEqual(self.calls[-1][0], "finalize")

    def test_exact_retry_is_idempotently_delegated_and_finalizes_again(self):
        self.invoke()
        first_digest = self.calls[0][1]
        self.calls.clear()
        result = self.invoke()
        self.assertEqual(self.calls[0], ("prepare", first_digest))
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(self.calls[-1][0], "finalize")

    def test_catalog_verification_failure_never_finalizes(self):
        def fail_catalog(run_id, entry, manifest):
            self.calls.append(("verify_catalog", run_id))
            raise RuntimeError("catalog mismatch")

        with self.assertRaisesRegex(RuntimeError, "catalog mismatch"):
            self.invoke(verify_catalog=fail_catalog)
        self.assertNotIn("finalize", [item[0] for item in self.calls])

    def test_different_remote_partition_is_rejected(self):
        wrong = dict(self.remote, sha256="0" * 64)
        with self.assertRaisesRegex(ValueError, "remote upload manifest"):
            self.invoke(upload_partition=lambda run_id, path: wrong)
        self.assertNotIn("register", [item[0] for item in self.calls])
        self.assertNotIn("finalize", [item[0] for item in self.calls])

    def test_missing_partition_path_is_rejected_before_upload(self):
        broken = dict(self.entry, path=str(self.root / "missing.sqlite"))
        with self.assertRaises(FileNotFoundError):
            self.invoke(export_partition=lambda run_id: broken)
        self.assertNotIn("upload", [item[0] for item in self.calls])


if __name__ == "__main__":
    unittest.main()
