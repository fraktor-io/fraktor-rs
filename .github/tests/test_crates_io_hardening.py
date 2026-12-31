# SPDX-License-Identifier: Apache-2.0
"""Regression tests for PR #248 review findings in crates-io.py and crates_io_decide.py."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

from release_test_support import (
    GITHUB,
    HELD_BACK,
    LOOPBACK,
    PUBLISHED_CRATES,
    REPOSITORY,
    CratesStub,
    crates_io_http,
    load_crates_io,
    workspace_metadata,
)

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
        self.remote_tags = f"{'1' * 40}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.1\n"

    def _make_manifest(self, version: str = "0.1.1"):
        lock = self.dir / "Cargo.lock"
        lock.write_bytes(b"# lock\n")
        crates_dir = self.dir / "package"
        crates_dir.mkdir(exist_ok=True)
        for idx, name in enumerate(PUBLISHED_CRATES):
            (crates_dir / f"{name}-{version}.crate").write_bytes(f"bytes-{idx}-{name}".encode())
        meta = workspace_metadata(version)
        manifest = crates.record_manifest(version, lock, crates_dir, self.dir / "manifest.json", meta)
        return lock, crates_dir, meta, manifest

    def test_retry_rejects_already_published_crate_with_checksum_mismatch(self):
        _, _, _, manifest = self._make_manifest("0.1.1")
        self.stub.add(PUBLISHED_CRATES[0], "0.1.1", sha=SHA, checksum="f" * 64)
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
        first = PUBLISHED_CRATES[0]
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
        delay = crates_io_http.parse_retry_after({"Retry-After": "Mon, 14 Dec 2026 12:00:45 GMT"}, now=now)
        self.assertEqual(delay, 45.0)

    def test_record_manifest_rejects_workspace_version_skew(self):
        lock = self.dir / "Cargo.lock"
        lock.write_bytes(b"# lock\n")
        crates_dir = self.dir / "package"
        crates_dir.mkdir()
        for name in PUBLISHED_CRATES:
            (crates_dir / f"{name}-0.1.1.crate").write_bytes(b"ok")
        skewed = workspace_metadata("0.1.1", version_overrides={"fraktor-actor-port": "0.1.0"})
        with self.assertRaises(crates.Stop) as ctx:
            crates.record_manifest("0.1.1", lock, crates_dir, self.dir / "m.json", skewed)
        self.assertIn("version skew", str(ctx.exception))

    def test_version_check_covers_crates_that_are_not_published(self):
        lock, crates_dir, _, manifest = self._make_manifest("0.1.1")
        self.assertTrue(HELD_BACK.isdisjoint(manifest.crates))
        for held_back in sorted(HELD_BACK):
            skewed = workspace_metadata("0.1.1", version_overrides={held_back: "0.1.0"})
            with self.subTest(held_back):
                with self.assertRaisesRegex(crates.Stop, f"version skew.*{held_back}"):
                    crates.record_manifest("0.1.1", lock, crates_dir, self.dir / "m.json", skewed)
                with self.assertRaisesRegex(crates.Stop, f"version skew.*{held_back}"):
                    crates.verify_crates(manifest, crates_dir, skewed)

    def test_a_version_published_by_hand_stops_the_loop_before_any_upload(self):
        """`v0.4.0` went out with an API token, so crates.io has no Trusted Publishing record of it."""
        _, _, _, manifest = self._make_manifest("0.1.1")
        for name, digest in manifest.crates.items():
            self.stub.add(name, "0.1.1", sha=SHA, checksum=digest, trust=False)
        publisher = mock.Mock()
        runtime = crates.Runtime(sleep=lambda _: None, git=lambda _r, _d: self.remote_tags, publisher=publisher)
        with mock.patch.dict(os.environ, self.env), self.assertRaisesRegex(crates.Stop, "trust/yank"):
            crates.publish_loop(manifest, SHA, "origin", 0.1, crates.Deadline(30), runtime)
        publisher.assert_not_called()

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
        code = (
            f"import sys; from pathlib import Path; sys.path.insert(0, {str(GITHUB)!r}); "
            f"from crates_io_decide import Stop; from crates_io_files import read_regular\n"
            f"try:\n"
            f"    read_regular(Path({str(fifo)!r}), 'Cargo.lock')\n"
            f"except Stop as err:\n"
            f"    print(err); sys.exit(42)\n"
        )
        proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=5, check=False)
        self.assertEqual(proc.returncode, 42, proc.stderr)
        self.assertIn("not a regular file", proc.stdout)

    def test_confirm_carries_retry_after_into_next_poll_wait(self):
        self.stub.fail_sequence["/index/"] = [(429, 120)] * 5
        self.stub.add("fraktor-actor-port", "0.1.1", sha=SHA, checksum="c" * 64)
        clock = [0.0]
        slept: list[float] = []

        def fake_sleep(sec: float) -> None:
            slept.append(sec)
            clock[0] += sec

        with mock.patch.dict(os.environ, self.env):
            crates.confirm_crate(
                "fraktor-actor-port",
                "0.1.1",
                "c" * 64,
                interval=20.0,
                deadline=crates.Deadline(1000.0, lambda: clock[0]),
                sleep=fake_sleep,
            )
        self.assertEqual(slept[-1], 120.0)

    def test_publish_loop_validates_worktree_lockfile_and_cargo_package_digest_and_timeout(self):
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

        target_dir = self.dir / "cargo-target"
        (target_dir / "package").mkdir(parents=True)
        expected_bytes = b"exact-verified-crate"
        expected_sha = hashlib.sha256(expected_bytes).hexdigest()
        seen_tampered: list[list[str]] = []

        def tampered_pkg_run(cmd, **_kwargs):
            seen_tampered.append(cmd)
            (target_dir / "package" / "fraktor-actor-port-0.1.1.crate").write_bytes(b"different-checkout-bytes")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with mock.patch.object(subprocess, "run", tampered_pkg_run), self.assertRaises(crates.Stop) as ctx:
            crates.cargo_publish("fraktor-actor-port", "0.1.1", expected_sha, crates.Deadline(10.0), target_dir)
        self.assertEqual(len(seen_tampered), 1)
        self.assertEqual(seen_tampered[0][:2], ["cargo", "package"])
        self.assertIn("aborting before upload", str(ctx.exception))

        clock = [100.0]
        dl = crates.Deadline(5.0, lambda: clock[0])
        seen_calls: list[tuple[list[str], float | None]] = []

        def matching_then_timeout_run(cmd, **kwargs):
            seen_calls.append((cmd, kwargs.get("timeout")))
            if cmd[:2] == ["cargo", "package"]:
                (target_dir / "package" / "fraktor-actor-port-0.1.1.crate").write_bytes(expected_bytes)
                clock[0] = 101.5
                return subprocess.CompletedProcess(cmd, 0, "", "")
            raise subprocess.TimeoutExpired(cmd, kwargs.get("timeout", 0))

        with mock.patch.object(subprocess, "run", matching_then_timeout_run), self.assertRaises(crates.Stop) as ctx:
            crates.cargo_publish("fraktor-actor-port", "0.1.1", expected_sha, dl, target_dir)
        self.assertEqual(len(seen_calls), 2)
        pub_cmd, pub_timeout = seen_calls[1]
        self.assertIn("--registry", pub_cmd)
        self.assertIn("crates-io", pub_cmd)
        self.assertEqual(pub_timeout, 3.5)
        self.assertIn("upload may have succeeded", str(ctx.exception))

    def test_cargo_publish_passes_explicit_target_dir_and_manifest_path(self):
        target_dir = self.dir / "custom-target"
        (target_dir / "package").mkdir(parents=True)
        mpath = self.dir / "other-checkout" / "Cargo.toml"
        data = b"verified-bytes"
        sha = hashlib.sha256(data).hexdigest()
        cmds: list[list[str]] = []

        def ok_run(cmd, **_kwargs):
            cmds.append(cmd)
            if cmd[:2] == ["cargo", "package"]:
                (target_dir / "package" / "fraktor-actor-port-0.1.1.crate").write_bytes(data)
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with mock.patch.object(subprocess, "run", ok_run):
            crates.cargo_publish("fraktor-actor-port", "0.1.1", sha, crates.Deadline(10.0), target_dir, mpath)
        self.assertIn("--target-dir", cmds[0])
        self.assertIn(str(target_dir), cmds[0])
        self.assertIn("--registry", cmds[0])
        self.assertEqual(cmds[0][cmds[0].index("--registry") + 1], "crates-io")
        self.assertIn("--manifest-path", cmds[0])
        self.assertIn(str(mpath), cmds[0])
        self.assertIn("--registry", cmds[1])
        self.assertEqual(cmds[1][cmds[1].index("--registry") + 1], "crates-io")
        self.assertIn("--manifest-path", cmds[1])
        self.assertIn(str(mpath), cmds[1])

    def test_cargo_commands_pin_verified_lockfile_over_env_override(self):
        target_dir = self.dir / "target"
        (target_dir / "package").mkdir(parents=True)
        mpath = self.dir / "Cargo.toml"
        workspace_lock = (self.dir / "Cargo.lock").resolve()
        data = b"crate-bytes"
        sha = hashlib.sha256(data).hexdigest()
        calls: list[tuple[list[str], dict | None]] = []

        def ok_run(cmd, **kwargs):
            calls.append((cmd, kwargs.get("env")))
            if cmd[:2] == ["cargo", "package"]:
                (target_dir / "package" / "fraktor-actor-port-0.1.1.crate").write_bytes(data)
            return subprocess.CompletedProcess(cmd, 0, "", "")

        alternate = str(self.dir / "alternate" / "Cargo.lock")
        with (
            mock.patch.dict(os.environ, {"CARGO_RESOLVER_LOCKFILE_PATH": alternate}),
            mock.patch.object(subprocess, "run", ok_run),
        ):
            crates.cargo_publish("fraktor-actor-port", "0.1.1", sha, crates.Deadline(10.0), target_dir, mpath)
        self.assertEqual([c[:2] for c, _ in calls], [["cargo", "package"], ["cargo", "publish"]])
        pinned = f"resolver.lockfile-path={json.dumps(str(workspace_lock))}"
        for cmd, env in calls:
            with self.subTest(cmd[1]):
                self.assertEqual(cmd[cmd.index("--config") + 1], pinned)
                self.assertIsNotNone(env)
                self.assertNotIn("CARGO_RESOLVER_LOCKFILE_PATH", env)

    def test_confirm_stops_immediately_on_terminal_registry_status(self):
        for label, prefix in (("checksum api", "/api/v1/crates/"), ("sparse index", "/index/")):
            with self.subTest(label):
                self.stub.crates.clear()
                self.stub.visible.clear()
                self.stub.fail.clear()
                self.stub.add("fraktor-actor-port", "0.1.1", sha=SHA, checksum="c" * 64)
                self.stub.fail[prefix] = 403
                clock = [0.0]
                slept: list[float] = []

                def fake_sleep(sec: float, log: list[float] = slept, now: list[float] = clock) -> None:
                    log.append(sec)
                    now[0] += sec

                with mock.patch.dict(os.environ, self.env), self.assertRaises(crates.Stop) as ctx:
                    crates.confirm_crate(
                        "fraktor-actor-port",
                        "0.1.1",
                        "c" * 64,
                        interval=20.0,
                        deadline=crates.Deadline(1000.0, lambda now=clock: now[0]),
                        sleep=fake_sleep,
                    )
                self.assertIn("403", str(ctx.exception))
                self.assertNotIn("timeout", str(ctx.exception))
                self.assertEqual(slept, [])

    def test_mismatched_tag_commit_and_untrusted_fresh_upload_rejected(self):
        _, _, _, manifest = self._make_manifest("0.1.1")
        wrong_tags = f"{'9' * 40}\trefs/tags/v0.1.1\n"
        publisher = mock.Mock()
        with mock.patch.dict(os.environ, self.env), self.assertRaises(crates.Stop) as ctx:
            crates.publish_loop(
                manifest,
                SHA,
                "origin",
                0.1,
                crates.Deadline(30),
                crates.Runtime(sleep=lambda _: None, git=lambda _r, _d: wrong_tags, publisher=publisher),
            )
        self.assertEqual(publisher.call_count, 0)
        self.assertIn(f"v0.1.1 at {SHA} does not match latest release tag", str(ctx.exception))
        self.assertNotIn("timeout", str(ctx.exception))

        # Annotated tag whose peeled SHA matches SHA is accepted, but untrusted post-upload record is rejected!
        annotated_tags = f"{'9' * 40}\trefs/tags/v0.1.1\n{SHA}\trefs/tags/v0.1.1^{{}}\n"

        def untrusted_pub(name: str) -> None:
            self.stub.add(name, "0.1.1", sha=SHA, checksum=manifest.crates[name], trust=False)

        with mock.patch.dict(os.environ, self.env), self.assertRaises(crates.Stop) as ctx:
            crates.publish_loop(
                manifest,
                SHA,
                "origin",
                0.1,
                crates.Deadline(30),
                crates.Runtime(sleep=lambda _: None, git=lambda _r, _d: annotated_tags, publisher=untrusted_pub),
            )
        self.assertIn("trust/yank", str(ctx.exception))

    def test_record_manifest_defaults_lockfile_to_manifest_workspace_and_allows_override(self):
        ws_a = self.dir / "ws-a"
        ws_b = self.dir / "ws-b"
        crates_dir = self.dir / "package"
        ws_a.mkdir()
        ws_b.mkdir()
        crates_dir.mkdir()
        lock_a = ws_a / "Cargo.lock"
        lock_b = ws_b / "Cargo.lock"
        lock_a.write_bytes(b"# lock A\n")
        lock_b.write_bytes(b"# lock B\n")
        (ws_b / "Cargo.toml").write_text("", encoding="utf-8")
        for idx, name in enumerate(PUBLISHED_CRATES):
            (crates_dir / f"{name}-0.1.1.crate").write_bytes(f"bytes-{idx}-{name}".encode())
        meta_path = self.dir / "meta.json"
        meta_path.write_text(json.dumps(workspace_metadata("0.1.1")), encoding="utf-8")
        out_default = self.dir / "manifest-default.json"
        proc_default = subprocess.run(
            [
                sys.executable,
                str(GITHUB / "crates-io.py"),
                "record-manifest",
                "--version",
                "0.1.1",
                "--crates-dir",
                str(crates_dir),
                "--output",
                str(out_default),
                "--metadata",
                str(meta_path),
                "--manifest-path",
                str(ws_b / "Cargo.toml"),
            ],
            cwd=ws_a,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc_default.returncode, 0, proc_default.stderr)
        recorded = crates.load_manifest(out_default)
        self.assertEqual(recorded.cargo_lock_sha256, hashlib.sha256(b"# lock B\n").hexdigest())

        out_explicit = self.dir / "manifest-explicit.json"
        proc_explicit = subprocess.run(
            [
                sys.executable,
                str(GITHUB / "crates-io.py"),
                "record-manifest",
                "--version",
                "0.1.1",
                "--crates-dir",
                str(crates_dir),
                "--output",
                str(out_explicit),
                "--metadata",
                str(meta_path),
                "--manifest-path",
                str(ws_b / "Cargo.toml"),
                "--lockfile",
                str(lock_a),
            ],
            cwd=ws_a,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc_explicit.returncode, 0, proc_explicit.stderr)
        explicit = crates.load_manifest(out_explicit)
        self.assertEqual(explicit.cargo_lock_sha256, hashlib.sha256(b"# lock A\n").hexdigest())

    def test_truncated_429_preserves_retry_after_and_mismatched_lockfile_rejected(self):
        class TruncatedBody:
            def __init__(self):
                self.read_called = False
                self.closed = False

            def read(self, _n=-1):
                self.read_called = True
                raise crates_io_http.http_client.IncompleteRead(b"ab", 3)

            def close(self):
                self.closed = True

        body_fp = TruncatedBody()
        err = urllib.error.HTTPError("http://127.0.0.1/x", 429, "Too Many Requests", {"Retry-After": "120"}, body_fp)
        with mock.patch.object(urllib.request, "urlopen", side_effect=err):
            resp = crates_io_http.http("http://127.0.0.1/x", crates.Deadline(10.0))
        self.assertTrue(body_fp.read_called)
        self.assertEqual(resp.code, 429)
        self.assertEqual(resp.retry_after, 120.0)

        lock, _, meta, manifest = self._make_manifest("0.1.1")
        other_manifest = self.dir / "other" / "Cargo.toml"
        other_manifest.parent.mkdir()
        other_manifest.write_text("", encoding="utf-8")
        with mock.patch.dict(os.environ, self.env), self.assertRaises(crates.Stop) as ctx:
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
                    manifest_path=other_manifest,
                ),
            )
        self.assertIn("does not match workspace Cargo.lock", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
