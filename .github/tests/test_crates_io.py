# SPDX-License-Identifier: Apache-2.0
"""Offline fail-first unit tests for .github/crates-io.py."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from release_test_support import (
    ALL_CRATES,
    EXPECTED_LAYERS,
    GITHUB,
    HELD_BACK,
    LOOPBACK,
    PUBLISHED_CRATES,
    PUBLISHED_DEPS,
    REPOSITORY,
    ROOT,
    CratesStub,
    crates_io_http,
    load_crates_io,
    workspace_metadata,
)

crates = load_crates_io()
SHA = "a" * 40


class PublishOrderTest(unittest.TestCase):
    def test_topological_order_fixture(self):
        plan = crates.compute_publish_order(workspace_metadata("0.1.0"))
        self.assertEqual(plan.layers, EXPECTED_LAYERS)
        self.assertNotIn("fraktor-examples", plan.ordered)

    def test_real_workspace_cargo_metadata_matches_layer_order(self):
        result = subprocess.run(
            [sys.executable, str(GITHUB / "crates-io.py"), "plan", "--manifest-path", str(ROOT / "Cargo.toml")],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertEqual([tuple(layer) for layer in payload["layers"]], list(EXPECTED_LAYERS))

    def test_new_library_and_non_library_members(self):
        metadata = workspace_metadata()
        root = metadata["workspace_root"]
        for name, folder, kind in (("new-lib", "crates", "lib"), ("cli", "crates", "bin"), ("helper", "tools", "lib")):
            metadata["workspace_members"].append(name)
            metadata["packages"].append(
                {
                    "id": name,
                    "name": name,
                    "manifest_path": f"{root}/{folder}/{name}/Cargo.toml",
                    "targets": [{"kind": [kind]}],
                    "dependencies": [{"name": PUBLISHED_CRATES[-1], "kind": "build"}],
                }
            )
        plan = crates.compute_publish_order(metadata)
        self.assertEqual(plan.layers, (*EXPECTED_LAYERS, ("new-lib",)))

    def test_cycle_rejection(self):
        cyclic_normal = workspace_metadata("0.1.0", extra_deps={"fraktor-actor-port": [("fraktor-actor", None)]})
        with self.assertRaises(crates.Stop) as ctx:
            crates.compute_publish_order(cyclic_normal)
        self.assertIn("cycle", str(ctx.exception))

        cyclic_build = workspace_metadata("0.1.0", extra_deps={"fraktor-stream-port": [("fraktor-stream", "build")]})
        with self.assertRaises(crates.Stop) as ctx:
            crates.compute_publish_order(cyclic_build)
        self.assertIn("cycle", str(ctx.exception))

        self_cycle = workspace_metadata("0.1.0", extra_deps={"fraktor-actor-port": [("fraktor-actor-port", None)]})
        with self.assertRaises(crates.Stop) as ctx:
            crates.compute_publish_order(self_cycle)
        self.assertIn("cycle", str(ctx.exception))

    def test_the_plan_holds_every_published_crate_after_its_dependencies(self):
        ordered = crates.compute_publish_order(workspace_metadata()).ordered
        self.assertEqual(len(ordered), 50)
        self.assertEqual(set(ordered), set(ALL_CRATES) - HELD_BACK)
        for crate, deps in PUBLISHED_DEPS.items():
            for dep in deps:
                self.assertLess(ordered.index(dep), ordered.index(crate), f"{dep} -> {crate}")

    def test_publish_setting_decides_who_is_in_the_plan(self):
        last = PUBLISHED_CRATES[-1]
        for publish, published in ((None, True), (["crates-io"], True), ([], False), (["internal"], False)):
            with self.subTest(publish=publish):
                plan = crates.compute_publish_order(workspace_metadata(publish={last: publish}))
                self.assertEqual(last in plan.ordered, published)
        for publish in (True, "crates-io", ["crates-io", 1]):
            with self.subTest(publish=publish), self.assertRaisesRegex(crates.Stop, "invalid publish setting"):
                crates.compute_publish_order(workspace_metadata(publish={last: publish}))
        with self.assertRaisesRegex(crates.Stop, "no workspace library is published"):
            crates.compute_publish_order(workspace_metadata(publish={crate: [] for crate in ALL_CRATES}))

    def test_a_published_crate_cannot_need_a_held_back_one(self):
        for kind in (None, "build"):
            needs = workspace_metadata(extra_deps={"fraktor-actor": [("fraktor-cluster-domain", kind)]})
            with self.assertRaisesRegex(crates.Stop, "fraktor-actor -> fraktor-cluster-domain"):
                crates.compute_publish_order(needs)
        dev_only = workspace_metadata(extra_deps={"fraktor-actor": [("fraktor-cluster-domain", "dev")]})
        self.assertEqual(crates.compute_publish_order(dev_only).layers, EXPECTED_LAYERS)

    def test_missing_workspace_member_rejected(self):
        missing = workspace_metadata("0.1.0", drop_crates={"fraktor-testkit-typed"})
        with self.assertRaises(crates.Stop):
            crates.compute_publish_order(missing)


class ManifestAndFileSecurityTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)

    def _populate_crates(self, version: str = "0.1.0") -> tuple[Path, Path, Path]:
        lock = self.dir / "Cargo.lock"
        lock.write_bytes(b"# lockfile content\n")
        crates_dir = self.dir / "package"
        crates_dir.mkdir()
        for idx, name in enumerate(PUBLISHED_CRATES):
            (crates_dir / f"{name}-{version}.crate").write_bytes(f"archive-{idx}-{name}-{version}".encode())
        manifest_path = self.dir / "manifest.json"
        crates.record_manifest(version, lock, crates_dir, manifest_path, workspace_metadata(version))
        return lock, crates_dir, manifest_path

    def test_record_and_verify_all_crates(self):
        _, crates_dir, manifest_path = self._populate_crates("0.1.0")
        manifest = crates.load_manifest(manifest_path)
        self.assertEqual(manifest.ordered, list(PUBLISHED_CRATES))
        crates.verify_crates(manifest, crates_dir)

    def test_verify_crates_fails_closed_on_sha256_mismatch_or_missing_or_symlink(self):
        _, crates_dir, manifest_path = self._populate_crates("0.1.0")
        manifest = crates.load_manifest(manifest_path)

        target = crates_dir / "fraktor-actor-0.1.0.crate"
        original = target.read_bytes()
        target.write_bytes(b"tampered-bytes")
        with self.assertRaises(crates.Stop) as ctx:
            crates.verify_crates(manifest, crates_dir)
        self.assertIn("SHA-256", str(ctx.exception))

        target.unlink()
        with self.assertRaises(crates.Stop):
            crates.verify_crates(manifest, crates_dir)

        other = self.dir / "other.crate"
        other.write_bytes(original)
        os.symlink(other, target)
        with self.assertRaises(crates.Stop) as ctx:
            crates.verify_crates(manifest, crates_dir)
        self.assertIn("symbolic link", str(ctx.exception))

    def test_copy_lock_accepts_regular_verified_file_only(self):
        artifact = self.dir / "artifact"
        artifact.mkdir()
        (artifact / "Cargo.lock").write_bytes(b"# lock\n")
        (artifact / ".cargo").mkdir()
        (artifact / ".cargo" / "config.toml").write_text("[registry]\n", encoding="utf-8")
        workspace = self.dir / "workspace"
        workspace.mkdir()
        digest = hashlib.sha256(b"# lock\n").hexdigest()

        crates.copy_lock(str(artifact), str(workspace / "Cargo.lock"), digest)
        self.assertEqual((workspace / "Cargo.lock").read_bytes(), b"# lock\n")
        self.assertEqual(sorted(p.name for p in workspace.iterdir()), ["Cargo.lock"])

    def test_copy_lock_rejects_symlinks_mismatch_and_path_traversal(self):
        digest = hashlib.sha256(b"# lock\n").hexdigest()
        secret = self.dir / "secret"
        secret.write_bytes(b"# lock\n")

        linked_lock = self.dir / "linked-lock"
        linked_lock.mkdir()
        os.symlink(secret, linked_lock / "Cargo.lock")
        with self.assertRaises(crates.Stop):
            crates.copy_lock(str(linked_lock), str(self.dir / "out1"), digest)

        real_art = self.dir / "real-art"
        real_art.mkdir()
        (real_art / "Cargo.lock").write_bytes(b"# lock\n")
        linked_dir = self.dir / "linked-dir"
        os.symlink(real_art, linked_dir)
        with self.assertRaises(crates.Stop):
            crates.copy_lock(str(linked_dir), str(self.dir / "out2"), digest)

        symlink_dest = self.dir / "dest-link"
        os.symlink(secret, symlink_dest)
        with self.assertRaises(crates.Stop):
            crates.copy_lock(str(real_art), str(symlink_dest), digest)

        with self.assertRaises(crates.Stop):
            crates.copy_lock(str(real_art), str(self.dir / "out3"), "0" * 64)

        with self.assertRaises(crates.Stop) as ctx:
            crates.copy_lock(str(real_art / ".." / "real-art"), str(self.dir / "out4"), digest)
        self.assertIn("path traversal", str(ctx.exception))


class StubHttpTest(unittest.TestCase):
    def setUp(self):
        self.stub = CratesStub()
        self.addCleanup(self.stub.close)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.output = self.dir / "github_output"
        self.output.write_text("", encoding="utf-8")
        self.env = {
            "CRATES_IO_API_URL": self.stub.url,
            "CRATES_INDEX_URL": self.stub.url + "/index",
            "GITHUB_REPOSITORY": REPOSITORY,
            "GITHUB_OUTPUT": str(self.output),
            "no_proxy": LOOPBACK,
            "NO_PROXY": LOOPBACK,
        }
        self.remote_tags = f"{'1' * 40}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.1\n"

    def test_precheck_published_vs_pending_and_user_agent(self):
        self.stub.add("fraktor-actor-port", "0.1.1", sha=SHA)
        with mock.patch.dict(os.environ, self.env):
            rt = crates.Runtime(sleep=lambda _: None, git=lambda _r, _d: self.remote_tags)
            rc_pub = crates.main(
                ["crates-io.py", "precheck", "--crate", "fraktor-actor-port", "--version", "0.1.1", "--sha", SHA], rt
            )
            self.assertEqual(rc_pub, 0)
            self.assertIn("action=published\n", self.output.read_text(encoding="utf-8"))

            self.output.write_text("", encoding="utf-8")
            rc_pend = crates.main(
                ["crates-io.py", "precheck", "--crate", "fraktor-actor", "--version", "0.1.1", "--sha", SHA], rt
            )
            self.assertEqual(rc_pend, 0)
            self.assertIn("action=pending\n", self.output.read_text(encoding="utf-8"))

        self.assertTrue(self.stub.requests)
        for _, _, headers in self.stub.requests:
            self.assertEqual(headers.get("User-Agent"), crates_io_http.USER_AGENT)

    def test_429_and_5xx_retry_backoff_recovers(self):
        self.stub.add("fraktor-actor-port", "0.1.1", sha=SHA)
        self.stub.fail_sequence["/api/v1/crates/fraktor-actor-port/0.1.1"] = [(429, 3), 503]
        slept: list[float] = []
        with mock.patch.dict(os.environ, self.env):
            rc = crates.main(
                ["crates-io.py", "precheck", "--crate", "fraktor-actor-port", "--version", "0.1.1", "--sha", SHA],
                crates.Runtime(sleep=slept.append, git=lambda _r, _d: self.remote_tags),
            )
        self.assertEqual(rc, 0)
        self.assertEqual(slept, [3.0, 2.0])

    def test_confirm_checksum_match_and_mismatch_fail_closed(self):
        good_sha = "c" * 64
        self.stub.add("fraktor-actor-port", "0.1.1", sha=SHA, checksum=good_sha)
        with mock.patch.dict(os.environ, self.env):
            rt = crates.Runtime(sleep=lambda _: None)
            ok = crates.main(
                [
                    "crates-io.py",
                    "confirm",
                    "--crate",
                    "fraktor-actor-port",
                    "--version",
                    "0.1.1",
                    "--sha256",
                    good_sha,
                    "--interval",
                    "0.1",
                    "--deadline",
                    "5",
                ],
                rt,
            )
            self.assertEqual(ok, 0)

            bad = crates.main(
                [
                    "crates-io.py",
                    "confirm",
                    "--crate",
                    "fraktor-actor-port",
                    "--version",
                    "0.1.1",
                    "--sha256",
                    "d" * 64,
                    "--interval",
                    "0.1",
                    "--deadline",
                    "5",
                ],
                rt,
            )
            self.assertEqual(bad, 1)

        index_reqs = [h for _, p, h in self.stub.requests if p.startswith("/index/")]
        self.assertEqual(index_reqs[0].get("Cache-Control"), "no-cache")

    def test_publish_loop_partial_failure_idempotent_resume(self):
        """Skip previously published crates and confirm the remainder."""
        version = "0.1.1"
        lock = self.dir / "Cargo.lock"
        lock.write_bytes(b"# lock\n")
        crates_dir = self.dir / "package"
        crates_dir.mkdir()
        for idx, name in enumerate(PUBLISHED_CRATES):
            (crates_dir / f"{name}-{version}.crate").write_bytes(f"crate-bytes-{idx}-{name}".encode())
        manifest_path = self.dir / "manifest.json"
        manifest = crates.record_manifest(version, lock, crates_dir, manifest_path, workspace_metadata(version))

        split = len(PUBLISHED_CRATES) // 2
        already_published = list(PUBLISHED_CRATES[:split])
        remaining = list(PUBLISHED_CRATES[split:])
        for name in already_published:
            self.stub.add(name, version, sha=SHA, checksum=manifest.crates[name])

        published_calls: list[str] = []

        def fake_publisher(crate_name: str) -> None:
            published_calls.append(crate_name)
            self.stub.add(crate_name, version, sha=SHA, checksum=manifest.crates[crate_name])

        with mock.patch.dict(os.environ, self.env):
            result = crates.publish_loop(
                manifest,
                SHA,
                "origin",
                interval=0.1,
                deadline=crates.Deadline(60),
                runtime=crates.Runtime(
                    sleep=lambda _: None, git=lambda _r, _d: self.remote_tags, publisher=fake_publisher
                ),
            )

        self.assertEqual(result["skipped"], already_published)
        self.assertEqual(result["published"], remaining)
        self.assertEqual(published_calls, remaining)

    def test_publish_loop_aborts_on_confirm_checksum_mismatch(self):
        version = "0.1.1"
        lock = self.dir / "Cargo.lock"
        lock.write_bytes(b"# lock\n")
        crates_dir = self.dir / "package"
        crates_dir.mkdir()
        for idx, name in enumerate(PUBLISHED_CRATES):
            (crates_dir / f"{name}-{version}.crate").write_bytes(f"crate-bytes-{idx}-{name}".encode())
        manifest = crates.record_manifest(
            version, lock, crates_dir, self.dir / "manifest.json", workspace_metadata(version)
        )

        published_calls: list[str] = []

        def tampered_publisher(crate_name: str) -> None:
            published_calls.append(crate_name)
            # Serve a wrong checksum on crates.io to trigger Fail-Closed abort!
            self.stub.add(crate_name, version, sha=SHA, checksum="f" * 64)

        with mock.patch.dict(os.environ, self.env), self.assertRaises(crates.Stop):
            crates.publish_loop(
                manifest,
                SHA,
                "origin",
                interval=0.1,
                deadline=crates.Deadline(60),
                runtime=crates.Runtime(
                    sleep=lambda _: None, git=lambda _r, _d: self.remote_tags, publisher=tampered_publisher
                ),
            )
        # Must abort after the very first crate without publishing the others!
        self.assertEqual(published_calls, [PUBLISHED_CRATES[0]])


if __name__ == "__main__":
    unittest.main()
