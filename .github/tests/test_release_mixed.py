# SPDX-License-Identifier: Apache-2.0
"""Offline Cargo workspaces from bump preparation through the release gate."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import chdir
from dataclasses import replace
from pathlib import Path
from unittest import mock

from release_test_support import GITHUB, REPOSITORY, load_gate, pull

import release_bump as bump
from crates_io_decide import compute_publish_order

gate = load_gate()


class MixedWorkspaceTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.env = dict(os.environ, CARGO_NET_OFFLINE="true", GIT_AUTHOR_NAME="Fixture", GIT_COMMITTER_NAME="Fixture",
                        GIT_AUTHOR_EMAIL="test@example.com", GIT_COMMITTER_EMAIL="test@example.com")
        self.cmd("git", "init", "-q")

    def cmd(self, *args):
        return subprocess.check_output(args, cwd=self.root, env=self.env, text=True, stderr=subprocess.STDOUT).strip()

    def workspace(self, private_version, *, all_private=False, dependency=None):
        deps = ['api = { version = "=0.1.0", path = "crates/api" }']
        for name in ("api", "middle", "private"):
            package = self.root / "crates" / name
            (package / "src").mkdir(parents=True)
            (package / "src/lib.rs").touch()
            fixed = name == "private" and private_version
            version = f'version = "{fixed}"' if fixed else 'version.workspace = true'
            content = f'[package]\nname = "{name}"\n{version}\nedition = "2021"\n'
            if name == "private" or all_private:
                content += "publish = false\n"
            if dependency and name != "private":
                child = "middle" if name == "api" else "private"
                section = dependency if name == "middle" else "dependencies"
                content += f'[{section}]\n{child} = {{ path = "../{child}", version = "0.1" }}\n'
            (package / "Cargo.toml").write_text(content)
        if private_version is not None:
            pin = private_version or "0.1.0"
            deps.append(f'alias = {{ package = "private", path = "./crates/private", version = "={pin}" }}')
        text = '[workspace]\nmembers = ["crates/*"]\nresolver = "2"\n[workspace.package]\nversion = "0.1.0"\n'
        (self.root / "Cargo.toml").write_text(text + "[workspace.dependencies]\n" + "\n".join(deps) + "\n")
        self.cmd("cargo", "generate-lockfile", "--offline")
        self.cmd("git", "add", ".")
        self.cmd("git", "commit", "-qm", "base")
        self.base = self.cmd("git", "rev-parse", "HEAD")

    def prepare(self, reject=None):
        proc = subprocess.run([sys.executable, str(GITHUB / "release-gate.py"), "set-version", "0.1.1"],
                              cwd=self.root, env=self.env, text=True, capture_output=True)
        if reject:
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn(reject, proc.stderr)
            self.assertEqual(self.cmd("git", "diff", "--name-only"), "")
            return
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.cmd("cargo", "generate-lockfile", "--offline")
        self.cmd("git", "add", "Cargo.toml", "Cargo.lock")

    def submit(self, *, reject=False):
        env = dict(self.env, GITHUB_REPOSITORY=REPOSITORY, GITHUB_SHA=self.base,
                   GITHUB_RUN_ATTEMPT="1", REHEARSAL="true", TARGET_VERSION="0.1.1")
        with chdir(self.root), mock.patch.dict(os.environ, env), mock.patch.object(bump.Bump, "submit") as submit:
            if reject:
                with self.assertRaisesRegex(gate.GateError, "Cargo.lock"):
                    bump.main()
                submit.assert_not_called()
            else:
                bump.main()
                submit.assert_called_once()

    def candidate(self):
        self.cmd("git", "commit", "-qm", "bump")
        sha = self.cmd("git", "rev-parse", "HEAD")
        before = self.cmd("git", "show", "HEAD^:Cargo.toml") + "\n"
        after = (self.root / "Cargo.toml").read_text()
        before_lock = self.cmd("git", "show", "HEAD^:Cargo.lock") + "\n"
        after_lock = (self.root / "Cargo.lock").read_text()
        diff = dict(files=["Cargo.toml", "Cargo.lock"], before=before, after=after,
                    before_lock=before_lock, after_lock=after_lock)
        return gate.Candidate(REPOSITORY, sha, before, after, tuple(diff["files"]),
                              (pull(sha, whole_diff=diff),), {}, True, 1, allow_lockfile=True,
                              parent_lock=before_lock, current_lock=after_lock)

    def tag(self, candidate):
        with chdir(self.root):
            return gate.check_candidate(
                "tag", candidate, metadata_loader=lambda: gate.load_verified_checkout_metadata(candidate.sha)
            )

    def check_valid(self, private_version):
        self.workspace(private_version)
        self.prepare()
        if private_version is not None:
            self.assertIn(f'version = "={private_version or "0.1.1"}"', (self.root / "Cargo.toml").read_text())
        self.submit()
        self.assertEqual(self.tag(self.candidate()), "v0.1.1")
        metadata = json.loads(self.cmd("cargo", "metadata", "--offline", "--no-deps", "--format-version", "1"))
        self.assertEqual(set(compute_publish_order(metadata).ordered), {"api", "middle"})
        self.assertEqual(self.cmd("git", "for-each-ref", "refs/tags"), "")

    def test_private_inheritor_changes_only_lock_entry(self):
        self.check_valid(None)

    def test_private_inheritor_updates_renamed_pin(self):
        self.check_valid("")

    def test_fixed_private_pin_stays_at_same_numeric_version(self):
        self.check_valid("0.1.0")

    def test_independent_fixed_private_pin_stays_at_other_version(self):
        self.check_valid("2.0.0")

    def corrupt_lock(self, expected, wrong):
        path = self.root / "Cargo.lock"
        original = path.read_text()
        mutated = original.replace(
            f'name = "private"\nversion = "{expected}"', f'name = "private"\nversion = "{wrong}"'
        )
        self.assertNotEqual(original, mutated)
        path.write_text(mutated)
        self.cmd("git", "add", "Cargo.lock")
        self.submit(reject=True)
        with self.assertRaisesRegex(gate.GateError, "Cargo.lock"):
            self.tag(self.candidate())

    def test_private_inherited_lock_cannot_stay_stale(self):
        self.workspace(None)
        self.prepare()
        self.corrupt_lock("0.1.1", "0.1.0")

    def test_fixed_private_lock_cannot_change(self):
        self.workspace("0.1.0")
        self.prepare()
        self.corrupt_lock("0.1.0", "0.1.1")

    def test_pr_diff_cannot_hide_fixed_private_change(self):
        self.workspace("0.1.0")
        self.prepare()
        candidate = self.candidate()
        diff = candidate.pulls[0]["whole_diff"]
        diff["after_lock"] = diff["after_lock"].replace('version = "0.1.0"', 'version = "0.1.1"')
        self.assertNotEqual(diff["after_lock"], candidate.current_lock)
        with self.assertRaisesRegex(gate.GateError, "PR #42"):
            self.tag(candidate)

    def test_tag_uses_committed_declaration_after_local_edit(self):
        self.workspace("0.1.0")
        self.prepare()
        candidate = self.candidate()
        manifest = self.root / "crates/private/Cargo.toml"
        manifest.write_text(manifest.read_text().replace('version = "0.1.0"', 'version.workspace = true'))
        self.assertEqual(self.tag(candidate), "v0.1.1")

    def test_inherited_lock_accepted_by_tag_gate(self):
        self.workspace(None)
        self.prepare()
        self.assertEqual(self.tag(self.candidate()), "v0.1.1")

    def test_all_private_does_not_prepare_release(self):
        self.workspace(None, all_private=True)
        self.prepare(reject="no crates.io")

    def test_normal_dependency_on_private_member_blocks_bump(self):
        self.workspace(None, dependency="dependencies")
        self.prepare(reject="depends on private")

    def test_build_dependency_on_private_member_blocks_bump(self):
        self.workspace(None, dependency="build-dependencies")
        self.prepare(reject="depends on private")

    def test_raw_metadata_reads_member_declarations(self):
        self.workspace("0.1.0")
        self.prepare()
        candidate = self.candidate()
        raw = self.cmd("cargo", "metadata", "--offline", "--no-deps", "--format-version", "1")
        self.assertEqual(self.tag(replace(candidate, metadata=json.loads(raw))), "v0.1.1")
        (self.root / "crates/private/Cargo.toml").unlink()
        with self.assertRaisesRegex(gate.GateError, "cannot read version declaration"):
            self.tag(replace(candidate, metadata=json.loads(raw)))

    def test_unstaged_lock_cannot_authorize_submission(self):
        self.workspace(None)
        self.prepare()
        self.cmd("git", "restore", "--staged", "Cargo.lock")
        self.submit(reject=True)
        self.cmd("git", "add", "Cargo.lock")
        self.submit()

    def test_external_metadata_requires_matching_version_sources(self):
        self.workspace("0.1.0")
        data = gate.capture_version_sources(gate.load_cargo_metadata(None, str(self.root / "Cargo.toml")))
        path = self.root / "metadata.json"
        path.write_text(json.dumps(data))
        self.assertEqual(gate.load_cargo_metadata(str(path)), data)
        for package in data["packages"]:
            inherited = package["inherits_version"]
            for value in (None, not inherited, int(inherited)):
                with self.subTest(name=package["name"], value=value):
                    if value is None:
                        del package["inherits_version"]
                    else:
                        package["inherits_version"] = value
                    path.write_text(json.dumps(data))
                    with self.assertRaisesRegex(gate.GateError, "inherits_version"):
                        gate.load_cargo_metadata(str(path))
            package["inherits_version"] = inherited

    def test_unstaged_fixed_version_cannot_hide_stale_staged_lock(self):
        self.workspace(None)
        self.prepare()
        lock = self.root / "Cargo.lock"
        valid = lock.read_text()
        stale = valid.replace('name = "private"\nversion = "0.1.1"', 'name = "private"\nversion = "0.1.0"')
        self.assertNotEqual(stale, valid)
        lock.write_text(stale)
        self.cmd("git", "add", "Cargo.lock")
        private = self.root / "crates/private/Cargo.toml"
        private.write_text(private.read_text().replace("version.workspace = true", 'version = "0.1.0"'))
        self.assertIn("version.workspace = true", self.cmd("git", "show", ":crates/private/Cargo.toml"))
        self.submit(reject=True)
        lock.write_text(valid)
        self.cmd("git", "add", "Cargo.lock")
        self.submit()
        self.assertIn('version = "0.1.0"', private.read_text())
