# SPDX-License-Identifier: Apache-2.0
"""Offline fail-first unit tests for .github/release-gate.py."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import test_release_standalone_locks as lockstep
from release_switch_support import TAG_PUSH_STEP, evaluate, field, step_text
from release_test_support import (
    ALL_CRATES,
    GITHUB,
    REPOSITORY,
    ROOT,
    VERSION_FILE,
    load_gate,
    pull,
    workspace_cargo_lock,
    workspace_cargo_toml,
    workspace_metadata,
)

gate = load_gate()
SHA = "a" * 40
ZERO_SHA = "0" * 40
VERIFY_STEP = "Verify squash-merged release candidate via release-gate.py"
GH_STUB = """#!/bin/sh
case "$*" in
  *"/files "*) number=${3%/files}; cat "$PULLS/${number##*/}.files" ;;
  "api repos/"*"/pulls") sha=${2%/pulls}; cat "$PULLS/${sha##*/}.json" 2>/dev/null || echo "[]" ;;
  *) echo "unexpected gh call: $*" >&2; exit 9 ;;
esac
"""
GIT_STUB = """#!/bin/sh
case " $* " in *" push "*) printf '%s\\n' "$*" >> "$PULLS/pushed"; exit 0 ;; esac
exec "$REAL_GIT" "$@"
"""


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


NO_VERSION = workspace_cargo_toml("0.1.0").replace('version = "0.1.0"\n', "", 1)


class LocateAndSetVersionTest(unittest.TestCase):
    def test_accepts_workspace_package_table(self):
        text = workspace_cargo_toml("0.1.0")
        located = gate.locate_version(text)
        self.assertEqual(located.version, "0.1.0")
        self.assertEqual(text[located.start : located.end], "0.1.0")

    def test_set_version_updates_workspace_package_and_internal_deps_only(self):
        before = workspace_cargo_toml("0.1.0")
        after = gate.set_version(before, "0.1.1")
        self.assertEqual(after, workspace_cargo_toml("0.1.1"))
        self.assertEqual(gate.locate_version(after).version, "0.1.1")

    def test_set_version_rejects_prerelease(self):
        with self.assertRaises(gate.GateError):
            gate.set_version(workspace_cargo_toml("0.1.0"), "0.2.0-rc.1")

    def test_set_version_rewrites_path_before_version_and_rejects_stale_pin(self):
        for dep_path in ("crates/actor/port", "./crates/actor/port", "crates/./actor/port"):
            with self.subTest(dep_path):
                manifest = (
                    '[workspace]\nmembers = []\n\n[workspace.package]\nversion = "0.1.0"\n\n'
                    "[workspace.dependencies]\n"
                    f'fraktor-actor-port = {{ path = "{dep_path}", version = "=0.1.0" }}\n'
                )
                updated = gate.set_version(manifest, "0.1.1")
                self.assertIn('version = "=0.1.1"', updated)

                stale = (
                    '[workspace]\nmembers = []\n\n[workspace.package]\nversion = "0.1.0"\n\n'
                    "[workspace.dependencies]\n"
                    f'fraktor-actor-port = {{ path = "{dep_path}", version = "0.2.0" }}\n'
                )
                with self.assertRaises(gate.GateError):
                    gate.set_version(stale, "0.1.1")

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
        self.assertIn("fraktor-stream-typed-kernel", crates)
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
            "no workspace version": make_candidate(parent=NO_VERSION, current=NO_VERSION),
            "first workspace version": make_candidate(parent=NO_VERSION),
            "no parent Cargo.toml": gate.Candidate(
                REPOSITORY, SHA, None, workspace_cargo_toml("0.1.1"), (VERSION_FILE,), (), {}, True
            ),
        }
        for label, cand in cases.items():
            with self.subTest(label):
                self.assertIsNone(gate.check_candidate("tag", cand))

    def test_missing_workspace_version_is_a_noop_in_tag_mode_only(self):
        for mode in ("release", "publish"):
            with self.subTest(mode), self.assertRaisesRegex(gate.GateError, "missing version"):
                gate.check_candidate(mode, make_candidate(parent=NO_VERSION, current=NO_VERSION), "v0.1.1")
        malformed = {
            "invalid TOML": NO_VERSION + 'name = "unterminated\n',
            "invalid version line": NO_VERSION.replace("edition", "version='0.1.0'\nedition", 1),
            "version mismatch": NO_VERSION.replace("edition", '"\\u0076ersion" = "0.1.0"\nedition', 1),
        }
        for message, manifest in malformed.items():
            with self.subTest(message), self.assertRaisesRegex(gate.GateError, message):
                gate.check_candidate("tag", make_candidate(current=manifest))

    def test_refusals(self):
        cases = {
            "unexpected diff file": make_candidate(changed=(VERSION_FILE, "crates/actor/bundle/src/lib.rs")),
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
                            "files": [VERSION_FILE, "crates/actor/bundle/src/lib.rs"],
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
                f"mod = importlib.util.module_from_spec(spec); sys.modules['rg'] = mod; spec.loader.exec_module(mod); "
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
            # The gate reads the standalone lockfiles of the candidate from Git, so the commit has to exist.
            identity = ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com"]
            subprocess.run(["git", "init", "-q"], cwd=d, check=True)
            for message in ("parent", "candidate"):
                subprocess.run([*identity, "commit", "-q", "--allow-empty", "-m", message], cwd=d, check=True)
            sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=d, text=True).strip()
            (d / "pulls.json").write_text(json.dumps([pull(sha)]), encoding="utf-8")
            (d / "tags").write_text(
                f"{'1' * 40}\trefs/tags/v0.1.0\n{'b' * 40}\trefs/tags/v0.1.0^{{}}\n", encoding="utf-8"
            )
            (d / "parents").write_text("1\n", encoding="utf-8")
            metadata = json.dumps(workspace_metadata("0.1.1")).replace(str(ROOT), str(d))
            (d / "meta.json").write_text(metadata, encoding="utf-8")

            args = [
                "check",
                "--mode",
                "tag",
                "--repository",
                REPOSITORY,
                "--sha",
                sha,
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
            elsewhere = self.run_gate(*args, "--lock-file", str(d / "none"), cwd=ROOT)
            self.assertEqual((elsewhere.returncode, elsewhere.stdout), (0, "v0.1.1\n"), elsewhere.stderr)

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
            self.assertEqual(self.run_gate("set-version", "0.2.0", "--file", str(path)).returncode, 0)
            read_res = self.run_gate("read-version", "--file", str(path))
            self.assertEqual((read_res.returncode, read_res.stdout), (0, "0.2.0\n"))
            self.assertEqual(path.read_text(encoding="utf-8"), workspace_cargo_toml("0.2.0"))


class TagReleasePushTest(lockstep.BumpCase):
    """Run the real steps of the tag-release job on a real repository, with only `gh` and `git push` stubbed."""

    def setUp(self) -> None:
        super().setUp()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.tools = Path(directory.name)
        for name, body in (("gh", GH_STUB), ("git", GIT_STUB)):
            (self.tools / name).write_text(body, encoding="utf-8")
            (self.tools / name).chmod(0o755)
        (self.repo / ".git" / "info" / "exclude").write_text(".github/\n", encoding="utf-8")
        (self.repo / ".github").mkdir()
        for module in ("release-gate.py", "release_gate_manifest.py", "release_workspace.py"):
            shutil.copy(GITHUB / module, self.repo / ".github" / module)
        self.git("remote", "add", "origin", ".")
        self.before = self.git("rev-parse", "HEAD")
        self.workflow = (GITHUB / "workflows" / "lib-bump-version.yml").read_text(encoding="utf-8")

    def release(self, version: str, ref: str | None = None) -> str:
        """Squash-merge a version bump whose pull request comes from `ref`, or from its release branch."""
        previous = gate.locate_version(self.read(VERSION_FILE)).version
        self.passes("set-version", version)
        self.passes("update-lockfiles", "--version", version)
        sha = self.commit()
        number = version.replace(".", "")
        row = {**pull(sha, version, previous, ref=ref, whole_diff=None), "number": int(number)}
        (self.tools / f"{sha}.json").write_text(json.dumps([row]), encoding="utf-8")
        changed = self.git("diff-tree", "--no-commit-id", "--name-only", "-r", f"{sha}^1", sha)
        (self.tools / f"{int(number)}.files").write_text(changed + "\n", encoding="utf-8")
        return sha

    def merge_source(self) -> str:
        self.write(lockstep.LIBRARY_SOURCE, self.read(lockstep.LIBRARY_SOURCE) + "// more\n")
        return self.commit()

    def merge_manifest_edit(self) -> str:
        self.write(VERSION_FILE, self.read(VERSION_FILE) + "# A dependency change without a version bump.\n")
        return self.commit()

    def run_step(self, name: str, github: dict, outputs: dict[str, str]) -> tuple[int, dict[str, str], str]:
        """Run a step with the `env` that its own expressions give it."""
        text = step_text(self.workflow, name)
        context = {
            "github": {"token": "read-token", **github},
            "steps": {"verify": {"outputs": outputs}, "app": {"outputs": {"token": "app-token"}}},
        }
        declared = re.findall(r"^          (\w+): (\$\{\{.*\}\})$", text.split("        run: |\n")[0], re.MULTILINE)
        output = self.tools / "output"
        output.write_text("", encoding="utf-8")
        env = {
            **os.environ,
            **lockstep.GIT_ENV,
            "PATH": f"{self.tools}{os.pathsep}{os.environ['PATH']}",
            "REAL_GIT": shutil.which("git") or "",
            "PULLS": str(self.tools),
            "PUSH_RELEASE_TAG": "true",
            "GITHUB_REPOSITORY": REPOSITORY,
            "GITHUB_SHA": github["sha"],
            "GITHUB_OUTPUT": str(output),
            "GITHUB_STEP_SUMMARY": str(self.tools / "summary"),
            **{key: str(evaluate(value, context) or "") for key, value in declared},
        }
        result = subprocess.run(
            ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", field(text, "run", 8) or "exit 9"],
            cwd=self.repo,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        written = dict(line.split("=", 1) for line in output.read_text(encoding="utf-8").splitlines())
        return result.returncode, written, result.stderr

    def verify_push(self, before: str | None = None) -> tuple[int, dict[str, str], str]:
        sha = self.git("rev-parse", "main")
        event = {"before": self.before if before is None else before}
        return self.run_step(VERIFY_STEP, {"sha": sha, "event": event}, {})

    def push_tag(self, outputs: dict[str, str]) -> tuple[int, str]:
        github = {"sha": self.git("rev-parse", "main"), "event": {"before": self.before}}
        code, _written, errors = self.run_step(TAG_PUSH_STEP, github, outputs)
        return code, errors

    def assert_tags(self, sha: str, version: str, before: str | None = None) -> None:
        code, outputs, errors = self.verify_push(before)
        self.assertEqual((code, outputs), (0, {"tag": f"v{version}", "candidate_sha": sha}), errors)
        code, errors = self.push_tag(outputs)
        self.assertEqual(code, 0, errors)
        self.assertEqual(self.git("rev-parse", f"refs/tags/v{version}"), sha)
        self.assertIn(f"refs/tags/v{version}", (self.tools / "pushed").read_text(encoding="utf-8"))

    def assert_no_release(self, before: str | None = None) -> None:
        code, outputs, errors = self.verify_push(before)
        self.assertEqual((code, outputs), (0, {"tag": "", "candidate_sha": ""}), errors)

    def assert_refused(self, *messages: str, before: str | None = None) -> None:
        code, outputs, errors = self.verify_push(before)
        self.assertNotEqual(code, 0, errors)
        self.assertEqual(outputs, {})
        for message in messages:
            self.assertIn(message, errors)

    def test_a_release_pushed_alone_is_tagged(self) -> None:
        self.assert_tags(self.release("0.1.0"), "0.1.0")

    def test_a_release_below_other_pull_requests_is_tagged_on_its_own_commit(self) -> None:
        self.merge_manifest_edit()
        release = self.release("0.1.0")
        self.merge_source()
        self.merge_manifest_edit()
        self.assertNotEqual(self.merge_source(), release)
        self.assert_tags(release, "0.1.0")
        # A rerun finds its own tag in place.
        self.assert_no_release()

    def test_a_push_without_a_version_change_requests_no_tag(self) -> None:
        self.merge_source()
        self.assert_no_release()
        self.merge_manifest_edit()
        self.merge_source()
        self.assert_no_release()

    def test_an_illegal_version_change_below_a_clean_commit_is_refused(self) -> None:
        bad = self.release("0.1.0", ref="feature/bump")
        self.merge_source()
        self.assert_refused(f"{bad} is not a squash merge of release/v0.1.0 into main")
        # A valid release above it does not hide it.
        self.release("0.2.0")
        self.assert_refused(f"{bad} is not a squash merge of release/v0.1.0 into main")

    def test_an_illegal_version_change_above_a_release_is_refused(self) -> None:
        self.release("0.1.0")
        bad = self.release("0.2.0", ref="feature/bump")
        self.assert_refused(f"{bad} is not a squash merge of release/v0.2.0 into main")

    def test_two_releases_in_one_push_are_refused(self) -> None:
        first, second = self.release("0.1.0"), self.release("0.2.0")
        self.merge_source()
        self.assert_refused("more than one release", first, second)
        # An operator recovers by tagging the older release by hand and rerunning the job.
        self.git("tag", "v0.1.0", first)
        self.assert_tags(second, "0.2.0")

    def test_a_push_without_a_before_commit_inspects_the_pushed_commit_alone(self) -> None:
        release = self.release("0.1.0")
        for before in (ZERO_SHA, ""):
            with self.subTest(before=before):
                code, outputs, errors = self.verify_push(before)
                self.assertEqual((code, outputs), (0, {"tag": "v0.1.0", "candidate_sha": release}), errors)
        self.merge_source()
        for before in (ZERO_SHA, ""):
            with self.subTest(before=before, top="source"):
                self.assert_no_release(before)

    def test_a_range_that_is_not_the_first_parent_history_is_refused(self) -> None:
        self.git("checkout", "-q", "-b", "side")
        side = self.merge_source()
        self.git("checkout", "-q", "main")
        self.release("0.1.0")
        outside = "is not on the first-parent history of"
        top = self.git("rev-parse", "main")
        cases = {"unknown": ("f" * 40, "::error::"), "not an ancestor": (side, outside), "no commit": (top, outside)}
        cases |= {"option": ("--all", "::error::"), "short": (self.before[:12], "::error::")}
        for label, (before, message) in cases.items():
            with self.subTest(label):
                self.assert_refused(message, before=before)
        self.git("merge", "-q", "--no-ff", "-m", "merge", "side")
        with self.subTest("ancestor through the second parent"):
            self.assert_refused(outside, before=side)

    def test_the_push_step_tags_only_a_commit_that_the_verify_step_named(self) -> None:
        push = step_text(self.workflow, TAG_PUSH_STEP)
        self.assertEqual(field(push, "CANDIDATE_SHA", 10), "${{ steps.verify.outputs.candidate_sha }}")
        self.assertNotIn("github.sha", push)

        self.git("checkout", "-q", "-b", "side")
        side = self.merge_source()
        self.git("checkout", "-q", "main")
        self.git("update-ref", "refs/remotes/origin/main", "main")
        good = {"tag": "v0.1.0", "candidate_sha": self.before}
        for label, change in {
            "no tag": {"tag": ""},
            "no commit": {"candidate_sha": ""},
            "a branch": {"candidate_sha": "main"},
            "a short commit": {"candidate_sha": self.before[:12]},
            "a commit outside main": {"candidate_sha": side},
            "an unknown commit": {"candidate_sha": "f" * 40},
        }.items():
            with self.subTest(label):
                code, errors = self.push_tag({**good, **change})
                self.assertEqual(code, 1, errors)
                self.assertIn("::error::Refusing to push release tag", errors)
        self.assertFalse((self.tools / "pushed").exists())
        self.assertEqual(self.git("tag", "--list"), "")
        self.assertEqual(self.push_tag(good)[0], 0)


if __name__ == "__main__":
    unittest.main()
