# SPDX-License-Identifier: Apache-2.0
"""Offline fail-first unit tests for .github/release-gate.py."""

from __future__ import annotations

import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from release_test_support import (
    ALL_CRATES,
    GITHUB,
    REPOSITORY,
    VERSION_FILE,
    load_gate,
    pull,
    workspace_cargo_lock,
    workspace_cargo_toml,
    workspace_metadata,
)

import release_bump as bump

gate = load_gate()
SHA = "a" * 40


def make_candidate(
    parent: str | None = None,
    current: str | None = None,
    changed: tuple[str, ...] = (VERSION_FILE,),
    pulls: list[dict] | None = None,
    tags: dict[str, str] | None = None,
    on_main: bool = True,
    parents: int = 1,
    metadata: dict | None = None,
):
    return gate.Candidate(
        repository=REPOSITORY,
        sha=SHA,
        parent=workspace_cargo_toml("0.1.0") if parent is None else parent,
        current=workspace_cargo_toml("0.1.1") if current is None else current,
        changed_files=tuple(changed),
        pulls=tuple([pull(SHA)] if pulls is None else pulls),
        tags={"v0.1.0": "b" * 40} if tags is None else tags,
        on_main=on_main,
        parents=parents,
        metadata=workspace_metadata("0.1.1") if metadata is None else metadata,
    )


class LocateAndSetVersionTest(unittest.TestCase):
    def test_accepts_workspace_package_table(self):
        text = workspace_cargo_toml("0.1.0")
        located = gate.locate_version(text)
        self.assertEqual(located.version, "0.1.0")
        self.assertEqual(text[located.start : located.end], "0.1.0")

    def test_set_version_updates_workspace_package_and_internal_deps_only(self):
        before = workspace_cargo_toml("0.1.0")
        after = gate.set_version(before, "0.1.1", set(ALL_CRATES))
        self.assertEqual(after, workspace_cargo_toml("0.1.1"))
        self.assertEqual(gate.locate_version(after).version, "0.1.1")

    def test_set_version_rejects_prerelease(self):
        with self.assertRaises(gate.GateError):
            gate.set_version(workspace_cargo_toml("0.1.0"), "0.2.0-rc.1", set(ALL_CRATES))

    def test_set_version_rewrites_path_before_version_and_rejects_stale_pin(self):
        for dep_path in ("crates/fraktor-actor-port", "./crates/fraktor-actor-port", "crates/./fraktor-actor-port"):
            with self.subTest(dep_path):
                manifest = (
                    '[workspace]\nmembers = []\n\n[workspace.package]\nversion = "0.1.0"\n\n'
                    "[workspace.dependencies]\n"
                    f'fraktor-actor-port = {{ path = "{dep_path}", version = "=0.1.0" }}\n'
                )
                updated = gate.set_version(manifest, "0.1.1", set(ALL_CRATES))
                self.assertIn('version = "=0.1.1"', updated)

                stale = (
                    '[workspace]\nmembers = []\n\n[workspace.package]\nversion = "0.1.0"\n\n'
                    "[workspace.dependencies]\n"
                    f'fraktor-actor-port = {{ path = "{dep_path}", version = "0.2.0" }}\n'
                )
                with self.assertRaises(gate.GateError):
                    gate.set_version(stale, "0.1.1", set(ALL_CRATES))

    def test_refused_shapes(self):
        cases = {
            "bom": "\ufeff" + workspace_cargo_toml("0.1.0"),
            "crlf": workspace_cargo_toml("0.1.0").replace("\n", "\r\n"),
            "missing table": "[workspace]\nmembers = []\n",
            "duplicate table": ('[workspace.package]\nversion = "0.1.0"\n[workspace.package]\nversion = "0.1.0"\n'),
            "no spaces": '[workspace.package]\nversion="0.1.0"\n',
            "two spaces": '[workspace.package]\nversion  = "0.1.0"\n',
            "quoted key": '[workspace.package]\n"version" = "0.1.0"\n',
            "single-quoted value": "[workspace.package]\nversion = '0.1.0'\n",
            "trailing comment": '[workspace.package]\nversion = "0.1.0" # bumped\n',
            "two versions": '[workspace.package]\nversion = "0.1.0"\nversion = "0.1.1"\n',
            "version in multiline string": (
                '[workspace.package]\ndescription = """\nversion = "9.9.9"\n"""\nversion = "0.1.0"\n'
            ),
            "leading zero": '[workspace.package]\nversion = "01.2.3"\n',
            "non-ascii digits": '[workspace.package]\nversion = "０.1.0"\n',
            "build metadata": '[workspace.package]\nversion = "0.1.0+build.1"\n',
            "no version": '[workspace.package]\nedition = "2021"\n',
            "invalid toml": '[workspace.package]\nversion = "0.1.0"\nname = "unterminated\n',
            "indented version": '[workspace.package]\n  version = "0.1.0"\n',
        }
        for label, text in cases.items():
            with self.subTest(label), self.assertRaises(gate.GateError):
                gate.locate_version(text)


class WorkspaceMetadataTest(unittest.TestCase):
    def test_accepts_lockstep_crates_excluding_examples(self):
        crates = gate.verify_workspace_metadata(workspace_metadata("0.1.1"), "0.1.1")
        self.assertEqual(crates, sorted(ALL_CRATES))
        self.assertIn("fraktor-stream-typed", crates)
        self.assertNotIn("fraktor-examples", crates)

    def test_rejects_version_skew_fail_closed(self):
        skewed = workspace_metadata("0.1.1", version_overrides={"fraktor-actor-port": "0.2.0"})
        with self.assertRaises(gate.GateError) as ctx:
            gate.verify_workspace_metadata(skewed, "0.1.1")
        self.assertIn("fraktor-actor-port", str(ctx.exception))

    def test_rejects_missing_workspace_member(self):
        missing_one = workspace_metadata("0.1.1", drop_crates={"fraktor-testkit-typed"})
        with self.assertRaises(gate.GateError) as ctx:
            gate.verify_workspace_metadata(missing_one, "0.1.1")
        self.assertIn("missing workspace member", str(ctx.exception))

    def test_rejects_missing_library_targets(self):
        meta = workspace_metadata()
        next(pkg for pkg in meta["packages"] if pkg["name"] in ALL_CRATES)["targets"] = []
        with self.assertRaisesRegex(gate.GateError, "invalid Cargo targets"):
            gate.verify_workspace_metadata(meta, "0.1.0")

    def test_rejects_duplicate_crate_rows_in_metadata(self):
        meta = workspace_metadata("0.1.1", drop_crates={"fraktor-testkit-typed"})
        dup = dict(meta["packages"][0])
        meta["packages"].append(dup)
        with self.assertRaises(gate.GateError) as ctx:
            gate.verify_workspace_metadata(meta, "0.1.1")
        self.assertIn("duplicate", str(ctx.exception))


class CheckCandidateTest(unittest.TestCase):
    def test_squash_release_pr_passes_tag_release_and_publish_modes(self):
        self.assertEqual(gate.check_candidate("tag", make_candidate()), "v0.1.1")
        tagged = make_candidate(tags={"v0.1.0": "b" * 40, "v0.1.1": SHA})
        self.assertEqual(gate.check_candidate("release", tagged, "v0.1.1"), "v0.1.1")
        self.assertEqual(gate.check_candidate("publish", tagged, "v0.1.1"), "v0.1.1")

    def test_tag_mode_noop_cases(self):
        cases = {
            "unchanged": make_candidate(current=workspace_cargo_toml("0.1.0")),
            "prerelease": make_candidate(current=workspace_cargo_toml("0.2.0-rc.1")),
            "already tagged on same commit": make_candidate(tags={"v0.1.1": SHA}),
            "no parent Cargo.toml": gate.Candidate(
                REPOSITORY, SHA, None, workspace_cargo_toml("0.1.1"), (VERSION_FILE,), (), {}, True
            ),
        }
        for label, cand in cases.items():
            with self.subTest(label):
                self.assertIsNone(gate.check_candidate("tag", cand))

    def test_refusals(self):
        cases = {
            "unexpected diff file": make_candidate(changed=(VERSION_FILE, "crates/fraktor-actor/src/lib.rs")),
            "edition change": make_candidate(
                current=workspace_cargo_toml("0.1.1").replace('edition = "2021"', 'edition = "2024"')
            ),
            "not on main": make_candidate(on_main=False),
            "merge commit": make_candidate(parents=2),
            "no pull request": make_candidate(pulls=[]),
            "fork pr": make_candidate(pulls=[pull(SHA, repo="someone/fraktor-rs")]),
            "wrong branch": make_candidate(pulls=[pull(SHA, ref="feature/bump")]),
            "unmerged pr": make_candidate(pulls=[pull(SHA, merged=False)]),
            "wrong base": make_candidate(pulls=[pull(SHA, base="develop")]),
            "newer tag exists": make_candidate(tags={"v0.1.0": "b" * 40, "v0.2.0": "c" * 40}),
            "two-digit newer tag": make_candidate(tags={"v10.0.0": "c" * 40}),
            "tag on another commit": make_candidate(tags={"v0.1.1": "c" * 40}),
            "version skew in metadata": make_candidate(
                metadata=workspace_metadata("0.1.1", version_overrides={"fraktor-actor": "0.1.0"})
            ),
            "whole diff touched source file": make_candidate(
                pulls=[
                    pull(
                        SHA,
                        whole_diff={
                            "files": [VERSION_FILE, "crates/fraktor-actor/src/lib.rs"],
                            "before": workspace_cargo_toml("0.1.0"),
                            "after": workspace_cargo_toml("0.1.1"),
                        },
                    )
                ]
            ),
            "whole diff missing": make_candidate(pulls=[pull(SHA, whole_diff=None)]),
        }
        for label, cand in cases.items():
            with self.subTest(label), self.assertRaises(gate.GateError):
                gate.check_candidate("tag", cand)

        with self.assertRaises(gate.GateError):
            gate.check_candidate("release", make_candidate(tags={"v0.1.1": SHA}), "v0.1.2")
        with self.assertRaises(gate.GateError):
            gate.check_candidate("release", make_candidate(), "v0.1.1")

    def test_downgrade_reaches_monotonicity_check(self):
        for label, tags in (("no tags", {}), ("older tag at parent version", {"v0.1.0": "b" * 40})):
            with self.subTest(label):
                cand = make_candidate(
                    current=workspace_cargo_toml("0.0.9"),
                    pulls=[pull(SHA, version="0.0.9")],
                    tags=tags,
                    metadata=workspace_metadata("0.0.9"),
                )
                with self.assertRaises(gate.GateError) as ctx:
                    gate.check_candidate("tag", cand)
                self.assertIn("0.0.9 must be greater than previous version 0.1.0", str(ctx.exception))

    def test_stale_lockfile_rejected_when_only_cargo_toml_changed(self):
        stale = gate.Candidate(
            **{
                **make_candidate().__dict__,
                "parent_lock": workspace_cargo_lock("0.1.0"),
                "current_lock": workspace_cargo_lock("0.1.0"),
            }
        )
        with self.assertRaises(gate.GateError) as ctx:
            gate.check_candidate("tag", stale)
        self.assertIn("fraktor-actor-port", str(ctx.exception))

        fresh = gate.Candidate(**{**stale.__dict__, "current_lock": workspace_cargo_lock("0.1.1")})
        self.assertEqual(gate.check_candidate("tag", fresh), "v0.1.1")

    def test_non_integer_lockfile_format_version_rejected(self):
        b_lock = workspace_cargo_lock("0.1.0")
        a_lock = workspace_cargo_lock("0.1.1")
        for label, fmt in (("float", "version = 4.0"), ("bool", "version = true")):
            with self.subTest(label):
                bad_after = a_lock.replace("version = 4\n", fmt + "\n", 1)
                with self.assertRaises(gate.GateError) as ctx:
                    gate.verify_lockfile_delta(b_lock, bad_after, "0.1.0", "0.1.1", set(ALL_CRATES))
                self.assertIn("format version", str(ctx.exception))
                bad_both = b_lock.replace("version = 4\n", fmt + "\n", 1)
                with self.assertRaises(gate.GateError):
                    gate.verify_lockfile_delta(bad_both, bad_after, "0.1.0", "0.1.1", set(ALL_CRATES))
                with self.assertRaises(gate.GateError):
                    gate.verify_lockfile_versions(bad_after, "0.1.1", set(ALL_CRATES))

    def test_requires_workspace_metadata_before_approval(self):
        cand = gate.Candidate(
            repository=REPOSITORY,
            sha=SHA,
            parent=workspace_cargo_toml("0.1.0"),
            current=workspace_cargo_toml("0.1.1"),
            changed_files=(VERSION_FILE,),
            pulls=(pull(SHA),),
            tags={"v0.1.0": "b" * 40},
            on_main=True,
            parents=1,
            metadata=None,
        )
        with self.assertRaises(gate.GateError) as ctx:
            gate.check_candidate("tag", cand)
        self.assertIn("metadata is required", str(ctx.exception))

    def test_allow_lockfile_accepts_workspace_bump_and_rejects_registry_tampering(self):
        b_lock = workspace_cargo_lock("0.1.0", ext_version="1.0.0")
        a_lock = workspace_cargo_lock("0.1.1", ext_version="1.0.0")
        pr_ok = pull(
            SHA,
            whole_diff={
                "files": [VERSION_FILE, "Cargo.lock"],
                "before": workspace_cargo_toml("0.1.0"),
                "after": workspace_cargo_toml("0.1.1"),
                "before_lock": b_lock,
                "after_lock": a_lock,
            },
        )
        cand_ok = gate.Candidate(
            REPOSITORY,
            SHA,
            workspace_cargo_toml("0.1.0"),
            workspace_cargo_toml("0.1.1"),
            (VERSION_FILE, "Cargo.lock"),
            (pr_ok,),
            {"v0.1.0": "b" * 40},
            True,
            1,
            workspace_metadata("0.1.1"),
            allow_lockfile=True,
            parent_lock=b_lock,
            current_lock=a_lock,
        )
        self.assertEqual(gate.check_candidate("tag", cand_ok), "v0.1.1")

        tampered_lock = workspace_cargo_lock("0.1.1", ext_version="1.0.1")
        cand_bad = gate.Candidate(**{**cand_ok.__dict__, "current_lock": tampered_lock})
        with self.assertRaises(gate.GateError):
            gate.check_candidate("tag", cand_bad)

        cand_missing = gate.Candidate(**{**cand_ok.__dict__, "current_lock": None})
        with self.assertRaises(gate.GateError):
            gate.check_candidate("tag", cand_missing)

        extra_table_lock = a_lock + '\n[metadata]\ninjected = "bad"\n'
        cand_extra_table = gate.Candidate(**{**cand_ok.__dict__, "current_lock": extra_table_lock})
        with self.assertRaises(gate.GateError):
            gate.check_candidate("tag", cand_extra_table)

        ex_entry = '\n[[package]]\nname = "fraktor-examples"\nversion = "0.1.0"\n'
        gate.verify_lockfile_delta(b_lock + ex_entry, a_lock + ex_entry, "0.1.0", "0.1.1", set(ALL_CRATES))

    def test_annotated_and_lightweight_tag_resolution_in_release_mode(self):
        annotated_ok = gate.remote_tags(f"{'9' * 40}\trefs/tags/v0.1.1\n{SHA}\trefs/tags/v0.1.1^{{}}\n")
        self.assertEqual(gate.check_candidate("release", make_candidate(tags=annotated_ok), "v0.1.1"), "v0.1.1")

        annotated_bad_peel = gate.remote_tags(f"{SHA}\trefs/tags/v0.1.1\n{'8' * 40}\trefs/tags/v0.1.1^{{}}\n")
        with self.assertRaises(gate.GateError):
            gate.check_candidate("release", make_candidate(tags=annotated_bad_peel), "v0.1.1")

        lightweight_ok = gate.remote_tags(f"{SHA}\trefs/tags/v0.1.1\n")
        self.assertEqual(gate.check_candidate("release", make_candidate(tags=lightweight_ok), "v0.1.1"), "v0.1.1")

        lightweight_bad = gate.remote_tags(f"{'7' * 40}\trefs/tags/v0.1.1\n")
        with self.assertRaises(gate.GateError):
            gate.check_candidate("release", make_candidate(tags=lightweight_bad), "v0.1.1")

    def test_checkout_metadata_fallback_reads_committed_sha_ignoring_hidden_worktree_edits(self):
        with self.assertRaises(gate.GateError):
            gate.load_verified_checkout_metadata("0" * 40)

        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            (repo / "crates" / "one" / "src").mkdir(parents=True)
            (repo / "Cargo.toml").write_text(
                '[workspace]\nresolver = "2"\nmembers = ["crates/one"]\n', encoding="utf-8"
            )
            member_toml = repo / "crates" / "one" / "Cargo.toml"
            member_toml.write_text('[package]\nname = "one"\nversion = "0.1.0"\nedition = "2021"\n', encoding="utf-8")
            (repo / "crates" / "one" / "src" / "lib.rs").write_text("", encoding="utf-8")
            git_env = {
                "GIT_AUTHOR_NAME": "Test",
                "GIT_AUTHOR_EMAIL": "test@example.com",
                "GIT_COMMITTER_NAME": "Test",
                "GIT_COMMITTER_EMAIL": "test@example.com",
            }
            for cmd in (["git", "init", "-q"], ["git", "add", "."], ["git", "commit", "-q", "-m", "init"]):
                res = subprocess.run(cmd, cwd=repo, env=git_env, capture_output=True, text=True, check=False)
                self.assertEqual(res.returncode, 0, res.stderr)
            sha = subprocess.run(
                ["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=True
            ).stdout.strip()

            # Hide a worktree version edit behind assume-unchanged so `git status --porcelain` stays empty.
            member_toml.write_text('[package]\nname = "one"\nversion = "0.1.1"\nedition = "2021"\n', encoding="utf-8")
            subprocess.run(
                ["git", "update-index", "--assume-unchanged", "crates/one/Cargo.toml"],
                cwd=repo,
                check=True,
                capture_output=True,
            )
            status = subprocess.run(
                ["git", "status", "--porcelain"], cwd=repo, capture_output=True, text=True, check=True
            ).stdout.strip()
            self.assertEqual(status, "")

            probe = (
                f"import json, sys; sys.path.insert(0, {str(GITHUB)!r}); "
                f"import importlib.util; "
                f"spec = importlib.util.spec_from_file_location('rg', {str(GITHUB / 'release-gate.py')!r}); "
                f"mod = importlib.util.module_from_spec(spec); sys.modules[spec.name] = mod; "
                f"spec.loader.exec_module(mod); "
                f"print(json.dumps(mod.load_verified_checkout_metadata({sha!r})))"
            )
            res = subprocess.run([sys.executable, "-c", probe], cwd=repo, capture_output=True, text=True, check=False)
            self.assertEqual(res.returncode, 0, res.stderr)
            meta = json.loads(res.stdout)
            versions = {pkg["name"]: pkg["version"] for pkg in meta["packages"]}
            self.assertEqual(versions, {"one": "0.1.0"})

    def test_check_next(self):
        self.assertEqual(gate.check_next(workspace_cargo_toml("0.1.0"), "0.1.1"), "0.1.1")
        for bad in ("0.1.0", "0.0.9", "0.2.0-rc.1", "v0.1.1"):
            with self.subTest(bad), self.assertRaises(gate.GateError):
                gate.check_next(workspace_cargo_toml("0.1.0"), bad)


class CommandLineTest(unittest.TestCase):
    def run_gate(self, *args: str, stdin: str = "", cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(GITHUB / "release-gate.py"), *args],
            cwd=cwd,
            input=stdin,
            capture_output=True,
            text=True,
            check=False,
        )

    def test_check_cli_end_to_end(self):
        with tempfile.TemporaryDirectory() as directory:
            d = Path(directory)
            (d / "parent").write_text(workspace_cargo_toml("0.1.0"), encoding="utf-8")
            (d / "current").write_text(workspace_cargo_toml("0.1.1"), encoding="utf-8")
            (d / "changed").write_text(VERSION_FILE + "\n", encoding="utf-8")
            (d / "pulls.json").write_text(json.dumps([pull(SHA)]), encoding="utf-8")
            (d / "tags").write_text(
                f"{'1' * 40}\trefs/tags/v0.1.0\n{'b' * 40}\trefs/tags/v0.1.0^{{}}\n", encoding="utf-8"
            )
            (d / "parents").write_text("1\n", encoding="utf-8")
            metadata = workspace_metadata("0.1.1")
            for package in metadata["packages"]:
                manifest = d / Path(package["manifest_path"]).relative_to(metadata["workspace_root"])
                package["manifest_path"] = str(manifest)
                if package.get("inherits_version"):
                    manifest.parent.mkdir(parents=True, exist_ok=True)
                    manifest.write_text(f'[package]\nname = "{package["name"]}"\nversion.workspace = true\n')
            metadata["workspace_root"] = str(d)
            (d / "meta.json").write_text(json.dumps(metadata), encoding="utf-8")

            args = [
                "check",
                "--mode",
                "tag",
                "--repository",
                REPOSITORY,
                "--sha",
                SHA,
                "--on-main",
                "true",
                "--parents",
                str(d / "parents"),
                "--parent-version",
                str(d / "parent"),
                "--version-file",
                str(d / "current"),
                "--changed-files",
                str(d / "changed"),
                "--pulls",
                str(d / "pulls.json"),
                "--remote-tags",
                str(d / "tags"),
                "--metadata",
                str(d / "meta.json"),
            ]
            result = self.run_gate(*args, cwd=d)
            self.assertEqual((result.returncode, result.stdout), (0, "v0.1.1\n"), result.stderr)

            (d / "Cargo.lock").write_text(workspace_cargo_lock("0.1.0"), encoding="utf-8")
            stale = self.run_gate(*args, cwd=d)
            self.assertNotEqual(stale.returncode, 0, stale.stdout)
            self.assertIn("Cargo.lock", stale.stderr)

            verify_ok = self.run_gate("verify-workspace", "--version", "0.1.1", "--metadata", str(d / "meta.json"))
            self.assertEqual(verify_ok.returncode, 0, verify_ok.stderr)

    def test_latest_tag_and_set_read_version_cli(self):
        latest = self.run_gate("latest-tag", stdin="v0.1.0\nv10.0.0\nv9.9.9\nv11.0.0-rc.1\nV12.0.0\nv013.0.0\n")
        self.assertEqual((latest.returncode, latest.stdout), (0, "v10.0.0\n"))

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "Cargo.toml"
            path.write_text(workspace_cargo_toml("0.1.0"), encoding="utf-8")
            for name in (*ALL_CRATES, "examples"):
                member = path.parent / ("examples" if name == "examples" else f"crates/{name}")
                (member / "src").mkdir(parents=True)
                (member / "src/lib.rs").touch()
                (member / "Cargo.toml").write_text(f'[package]\nname = "{name}"\nversion.workspace = true\n')
            self.assertEqual(self.run_gate("set-version", "0.2.0", "--file", str(path)).returncode, 0)
            read_res = self.run_gate("read-version", "--file", str(path))
            self.assertEqual((read_res.returncode, read_res.stdout), (0, "0.2.0\n"))
            self.assertEqual(path.read_text(encoding="utf-8"), workspace_cargo_toml("0.2.0"))


class BumpResumeTests(unittest.TestCase):
    """Replay Git database and PR operations without remote credentials or writes."""

    def setUp(self):
        self.tip = None
        self.base, self.tree, self.sha = "a" * 40, "b" * 40, "c" * 40
        self.plan = bump.Bump("0.1.1", self.base, self.tree, True)
        self.ref = "refs/heads/release/v0.1.1"
        self.commit = dict(sha=self.sha, tree=dict(sha=self.tree), parents=[dict(sha=self.base)])
        repo = dict(full_name=REPOSITORY)
        self.pr = dict(number=17, state="open", draft=True,
                       base=dict(repo=repo, ref="main", sha=self.base),
                       head=dict(repo=repo, ref=self.plan.branch, sha=self.sha))
        self.rows = []
        self.writes = []
        self.delay = 0
        self.failure = ""
        self.sleep = self.enterContext(mock.patch.object(bump.time, "sleep"))
        self.enterContext(mock.patch.object(bump, "git", return_value=self.tree))
        self.enterContext(mock.patch.object(bump, "api", side_effect=self.request))

    def request(self, path, data=None, *, pages=False):
        if data is not None:
            self.writes.append(path)
        if path == "git/ref/heads/main":
            return dict(ref="refs/heads/main", object=dict(sha=self.base))
        if path == "git/matching-refs/heads/release/v0.1.1":
            return [] if not self.tip else [dict(ref=self.ref, object=dict(type="commit", sha=self.tip))]
        if path == "git/trees":
            return dict(sha=self.tree)
        if path == "git/commits":
            self.assertEqual(data["parents"], [self.base])
            self.assertEqual(data["tree"], self.tree)
            return self.commit
        if path == "git/refs":
            self.assertEqual(data, dict(ref=self.ref, sha=self.sha))
            if self.failure == "competing-creator":
                self.failure = ""
                self.assertTrue(self.run_plan().endswith("/17"))
            if self.tip:
                raise subprocess.CalledProcessError(1, "ref conflict")
            self.tip = self.sha
            if self.failure == "before-pr":
                raise subprocess.TimeoutExpired("ref acknowledgment", 1)
            return dict(ref=self.ref, object=dict(sha=self.tip))
        if path == f"git/commits/{self.sha}":
            return self.commit
        if path.startswith("pulls?"):
            self.assertTrue(pages)
            self.assertIn("state=all&head=fraktor-io%3Arelease%2Fv0.1.1", path)
            if self.rows and self.delay:
                self.delay -= 1
                return [[]]
            return [self.rows[:1], self.rows[1:]]
        if path == "pulls":
            self.assertEqual((data["head"], data["base"], data["draft"]), (self.plan.branch, "main", True))
            self.assertFalse(self.rows, "duplicate PR submission")
            self.rows.append(self.pr)
            if self.failure == "lost":
                raise subprocess.TimeoutExpired("approval response", 1)
            if self.failure == "unknown":
                self.rows.clear()
                raise subprocess.CalledProcessError(1, "approval")
            return self.pr
        if path == "pulls/17":
            if self.failure == "moving":
                self.tip = "d" * 40
            return self.pr
        self.fail(path)

    def run_plan(self, first=True):
        return self.plan.submit([], first)

    def test_dispatch_validates_repository_version_tree_and_lockfile_before_writes(self):
        env = dict(GITHUB_REPOSITORY=REPOSITORY, GITHUB_SHA=self.base, REHEARSAL="true",
                   GITHUB_RUN_ATTEMPT="1", TARGET_VERSION=self.plan.version)
        files = {
            ("rev-parse", "HEAD"): self.base,
            ("diff", "--name-only", self.base, self.tree): "Cargo.toml\nCargo.lock\n",
            ("show", f"{self.base}:Cargo.toml"): workspace_cargo_toml(),
            ("show", f"{self.tree}:Cargo.toml"): workspace_cargo_toml("0.1.1"),
            ("show", f"{self.base}:Cargo.lock"): workspace_cargo_lock(),
            ("show", f"{self.tree}:Cargo.lock"): workspace_cargo_lock("0.1.1"),
            ("write-tree",): self.tree,
            ("rev-parse", "HEAD^{tree}"): "f" * 40,
        }
        with (
            mock.patch.dict(bump.os.environ, env, clear=True),
            mock.patch.object(bump, "git", side_effect=lambda *args: files[args]),
            mock.patch.object(bump, "staged_metadata", return_value=workspace_metadata("0.1.1")) as metadata,
        ):
            for changes in (dict(GITHUB_REPOSITORY="fork/project"), dict(TARGET_VERSION="0.1.2"),
                            dict(GITHUB_SHA="f" * 40)):
                with mock.patch.dict(bump.os.environ, changes), self.assertRaises(bump.GateError):
                    bump.main()
            with mock.patch.dict(files, {("show", f"{self.tree}:Cargo.lock"): workspace_cargo_lock("0.1.1", "2.0.0")}):
                with self.assertRaises(bump.GateError):
                    bump.main()
            self.assertFalse(self.writes)
            self.assertTrue(bump.main().endswith("/17"))
            self.assertTrue(bump.main().endswith("/17"))
            metadata.assert_called_with(self.tree)
            self.assertEqual(self.writes, ["git/trees", "git/commits", "git/refs", "pulls"])

    def test_unavailable_or_missing_search_evidence_blocks_creation(self):
        for response in (None, [], [None]):
            with mock.patch.object(bump, "api", side_effect=lambda path, **kw: response if path.startswith("pulls?") else self.request(path, **kw)):
                with self.assertRaises(bump.GateError):
                    self.run_plan()
            self.assertFalse(self.writes)

    def test_initial_creation_and_repeated_dispatch(self):
        self.assertEqual(self.run_plan(), f"https://github.com/{REPOSITORY}/pull/17")
        self.assertTrue(self.run_plan().endswith("/17"))
        self.assertEqual(self.writes, ["git/trees", "git/commits", "git/refs", "pulls"])

    def test_interrupted_before_pr_leaves_branch_for_inspection(self):
        self.failure = "before-pr"
        with self.assertRaises(subprocess.TimeoutExpired):
            self.run_plan()
        with self.assertRaisesRegex(bump.GateError, "inspect manually"):
            self.run_plan()
        self.assertEqual(self.tip, self.sha)
        self.assertEqual(self.writes, ["git/trees", "git/commits", "git/refs"])

    def test_lost_response_and_delayed_listing_only_read_back(self):
        self.failure, self.delay = "lost", 2
        self.assertTrue(self.run_plan().endswith("/17"))
        self.assertEqual(self.sleep.call_args_list, [mock.call(2), mock.call(4)])
        self.assertTrue(self.run_plan(False).endswith("/17"))
        self.assertEqual(self.writes.count("pulls"), 1)

    def test_unknown_outcome_never_resubmits(self):
        self.failure = "unknown"
        for _ in range(2):
            with self.assertRaisesRegex(bump.GateError, "inspect manually"):
                self.run_plan()
        self.assertEqual(self.sleep.call_count, 6)
        self.assertEqual(self.writes.count("pulls"), 1)

    def test_competing_dispatch_only_ref_creator_can_submit(self):
        self.failure = "competing-creator"
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_plan()
        self.assertTrue(self.run_plan().endswith("/17"))
        self.assertEqual(self.writes.count("git/refs"), 2)
        self.assertEqual(self.writes.count("pulls"), 1)
        self.assertEqual(self.tip, self.sha)

    def test_closed_ambiguous_or_mismatched_pr_cannot_be_reused(self):
        self.tip = self.sha
        for key, value in (("state", "closed"), ("draft", False), ("base.ref", "other"), ("head.ref", "release/v0.1.2"),
                           ("base.sha", self.tree), ("head.sha", self.tree), ("base.repo.full_name", "other/repo"),
                           ("head.repo.full_name", "other/repo")):
            with self.subTest(key=key):
                row = copy.deepcopy(self.pr)
                target = row
                for part in key.split(".")[:-1]:
                    target = target[part]
                target[key.split(".")[-1]] = value
                self.rows = [row]
                with self.assertRaises(bump.GateError):
                    self.run_plan()
        self.rows = [self.pr, self.pr]
        with self.assertRaisesRegex(bump.GateError, "multiple"):
            self.run_plan()
        self.assertFalse(self.writes)

    def test_wrong_parent_tree_or_moving_head_stops(self):
        self.tip, self.rows = self.sha, [self.pr]
        for changes in (dict(parents=[dict(sha=self.tree)]), dict(tree=dict(sha=self.base)), dict(sha=self.base)):
            with mock.patch.dict(self.commit, changes), self.assertRaises(bump.GateError):
                self.run_plan()
        self.failure = "moving"
        with self.assertRaisesRegex(bump.GateError, "changed"):
            self.run_plan()
        self.assertFalse(self.writes)

    def test_no_branch_on_rerun_or_prior_pr_stops(self):
        with self.assertRaises(bump.GateError):
            self.run_plan(False)
        self.rows = [dict(self.pr, state="closed")]
        with self.assertRaises(bump.GateError):
            self.run_plan()
        self.assertFalse(self.writes)


class ReleaseSelectionTests(unittest.TestCase):
    def metadata(self):
        packages = [
            dict(id=name, name=name, manifest_path=f"/ws/crates/{name}/Cargo.toml", publish=publish,
                 dependencies=[], targets=[{"kind": ["lib"]}])
            for name, publish in (("api", None), ("core", ["crates-io"]), ("private", []), ("other", ["internal"]))
        ]
        return dict(packages=packages, workspace_root="/ws", workspace_members=[p["id"] for p in packages])

    def test_private_and_alternate_registry_are_not_targets(self):
        from release_workspace import library_packages
        meta = self.metadata()
        meta["packages"][0]["dependencies"] = [dict(name="private", kind="dev")]
        self.assertEqual(set(library_packages(meta)), {"api", "core"})

    def test_rehearsal_does_not_authorize_an_all_private_workspace(self):
        from release_workspace import library_packages, workspace_libraries
        meta = self.metadata()
        for pkg in meta["packages"]:
            pkg["publish"] = []
        self.assertEqual(len(workspace_libraries(meta)), 4)
        with self.assertRaisesRegex(ValueError, "no crates.io"):
            library_packages(meta)
        del meta["packages"][0]["publish"]
        with self.assertRaisesRegex(ValueError, "missing publish"):
            library_packages(meta)

    def test_transitive_private_dependency_blocks_cutover(self):
        from release_workspace import library_packages
        for kind in (None, "build"):
            meta = self.metadata()
            meta["packages"][0]["dependencies"] = [dict(name="core", kind=None)]
            meta["packages"][1]["dependencies"] = [dict(name="private", kind=kind, optional=True, rename="alias")]
            with self.assertRaisesRegex(ValueError, "private"):
                library_packages(meta)


if __name__ == "__main__":
    unittest.main()
