# SPDX-License-Identifier: Apache-2.0
"""Regression tests for PR #248 review findings in crates-io.py and crates_io_decide.py."""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

from release_test_support import ALL_CRATES, LOOPBACK, REPOSITORY, CratesStub, load_crates_io, workspace_metadata

crates = load_crates_io()
SHA = "a" * 40


class HardeningRegressionTest(unittest.TestCase):
    def setUp(self):
        self.stub = CratesStub()
        self.addCleanup(self.stub.close)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.env = {
            "CRATES_IO_API_URL": self.stub.url,
            "CRATES_INDEX_URL": self.stub.url + "/index",
            "GITHUB_REPOSITORY": REPOSITORY,
            "no_proxy": LOOPBACK,
            "NO_PROXY": LOOPBACK,
        }
        self.remote_tags = f"{'1' * 40}\trefs/tags/v0.1.0\n{'2' * 40}\trefs/tags/v0.1.1\n"

    def _make_manifest(self, version: str = "0.1.1"):
        lock = self.dir / "Cargo.lock"
        lock.write_bytes(b"# lock\n")
        crates_dir = self.dir / "package"
        crates_dir.mkdir(exist_ok=True)
        for idx, name in enumerate(ALL_CRATES):
            (crates_dir / f"{name}-{version}.crate").write_bytes(f"bytes-{idx}-{name}".encode())
        meta = workspace_metadata(version)
        manifest = crates.record_manifest(version, lock, crates_dir, self.dir / "manifest.json", meta)
        return lock, crates_dir, meta, manifest

    def test_retry_rejects_already_published_crate_with_checksum_mismatch(self):
        _, _, _, manifest = self._make_manifest("0.1.1")
        self.stub.add(ALL_CRATES[0], "0.1.1", sha=SHA, checksum="f" * 64)
        called: list[str] = []
        with mock.patch.dict(os.environ, self.env), self.assertRaises(crates.Stop):
            crates.publish_loop(
                manifest,
                SHA,
                "origin",
                0.1,
                crates.Deadline(30),
                crates.Runtime(sleep=lambda _: None, git=lambda _r, _d: self.remote_tags, publisher=called.append),
            )
        self.assertEqual(called, [])

    def test_invalid_interval_rejected_before_any_publish(self):
        _, _, _, manifest = self._make_manifest("0.1.1")
        called: list[str] = []
        with mock.patch.dict(os.environ, self.env), self.assertRaises(crates.Stop):
            crates.publish_loop(
                manifest,
                SHA,
                "origin",
                0,
                crates.Deadline(30),
                crates.Runtime(sleep=lambda _: None, git=lambda _r, _d: self.remote_tags, publisher=called.append),
            )
        self.assertEqual(called, [])

    def test_independent_api_vs_sparse_index_checksum_mismatch_aborts(self):
        _, _, _, manifest = self._make_manifest("0.1.1")
        first = ALL_CRATES[0]
        good = manifest.crates[first]
        bad = "f" * 64

        for label, api_ck, idx_ck in (("api-only", bad, good), ("index-only", good, bad)):
            with self.subTest(label):
                self.stub.crates.clear()
                self.stub.visible.clear()
                called: list[str] = []

                def pub(name: str, api_val: str = api_ck, idx_val: str = idx_ck, log: list[str] = called) -> None:
                    log.append(name)
                    self.stub.add(name, "0.1.1", sha=SHA, checksum=api_val, index_checksum=idx_val)

                with mock.patch.dict(os.environ, self.env), self.assertRaises(crates.Stop):
                    crates.publish_loop(
                        manifest,
                        SHA,
                        "origin",
                        0.1,
                        crates.Deadline(30),
                        crates.Runtime(sleep=lambda _: None, git=lambda _r, _d: self.remote_tags, publisher=pub),
                    )
                self.assertEqual(called, [first])

    def test_semver_ordering_rejects_9_10_0_when_10_0_0_exists(self):
        self.stub.add("fraktor-actor-port", "9.9.9", sha=SHA)
        self.stub.add("fraktor-actor-port", "10.0.0", sha=SHA)
        tags = f"{'1' * 40}\trefs/tags/v9.10.0\n"
        with mock.patch.dict(os.environ, self.env):
            rc = crates.main(
                ["crates-io.py", "precheck", "--crate", "fraktor-actor-port", "--version", "9.10.0", "--sha", SHA],
                crates.Runtime(sleep=lambda _: None, git=lambda _r, _d: tags),
            )
        self.assertEqual(rc, 1)

    def test_retry_after_http_date_is_parsed(self):
        now = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
        delay = crates.parse_retry_after({"Retry-After": "Mon, 14 Dec 2026 12:00:45 GMT"}, now=now)
        self.assertEqual(delay, 45.0)

    def test_record_manifest_rejects_workspace_version_skew(self):
        lock = self.dir / "Cargo.lock"
        lock.write_bytes(b"# lock\n")
        crates_dir = self.dir / "package"
        crates_dir.mkdir()
        for name in ALL_CRATES:
            (crates_dir / f"{name}-0.1.1.crate").write_bytes(b"ok")
        skewed = workspace_metadata("0.1.1", version_overrides={"fraktor-actor-port": "0.1.0"})
        with self.assertRaises(crates.Stop) as ctx:
            crates.record_manifest("0.1.1", lock, crates_dir, self.dir / "m.json", skewed)
        self.assertIn("version skew", str(ctx.exception))

    def test_verify_crates_rejects_missing_or_reordered_manifest_plan(self):
        _, crates_dir, meta, manifest = self._make_manifest("0.1.1")
        swapped = crates.Manifest(
            manifest.version,
            manifest.cargo_lock_sha256,
            (manifest.layers[1], manifest.layers[0], *manifest.layers[2:]),
            manifest.crates,
        )
        with self.assertRaises(crates.Stop):
            crates.verify_crates(swapped, crates_dir, meta)

    def test_fifo_rejected_without_blocking(self):
        fifo = self.dir / "Cargo.lock"
        os.mkfifo(fifo)
        with self.assertRaises(crates.Stop) as ctx:
            crates.read_regular(fifo, "Cargo.lock")
        self.assertIn("not a regular file", str(ctx.exception))

    def test_publish_loop_validates_worktree_lockfile_and_cargo_registry_timeout(self):
        lock, crates_dir, meta, manifest = self._make_manifest("0.1.1")
        lock.write_bytes(b"# tampered lock\n")
        with mock.patch.dict(os.environ, self.env), self.assertRaises(crates.Stop):
            crates.publish_loop(
                manifest,
                SHA,
                "origin",
                0.1,
                crates.Deadline(30),
                crates.Runtime(
                    sleep=lambda _: None,
                    git=lambda _r, _d: self.remote_tags,
                    metadata=meta,
                    lockfile=lock,
                    crates_dir=crates_dir,
                ),
            )

        seen_cmds: list[list[str]] = []

        def fake_run(cmd, **_kwargs):
            seen_cmds.append(cmd)
            raise subprocess.TimeoutExpired(cmd, 5.0)

        with mock.patch.object(subprocess, "run", fake_run), self.assertRaises(crates.Stop) as ctx:
            crates.cargo_publish("fraktor-actor-port", crates.Deadline(5.0))
        self.assertIn("--registry", seen_cmds[0])
        self.assertIn("crates-io", seen_cmds[0])
        self.assertIn("upload may have succeeded", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
