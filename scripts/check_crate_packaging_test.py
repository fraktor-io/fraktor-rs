#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-First unit tests for scripts/check_crate_packaging.py (#242)."""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_crate_packaging

SAMPLE_LICENSE = b"Apache License\nVersion 2.0, January 2004\n   END OF TERMS AND CONDITIONS\n"
SAMPLE_NOTICE = b"fraktor-rs\nApache Pekko derived notice\n"
ORIGINAL_NOTICE = b"fraktor-rs\nCopyright 2026 Sample Holder\n"
MIXED_NOTICE = ORIGINAL_NOTICE + b"\nApache Pekko derived notice\n"
VALID_CARGO_TOML = """[package]
name = "fraktor-sample"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
exclude = ["**/*.qnt"]
"""


def _write_repo(root: Path, crate_rel: str = "crates/sample/bundle", cargo_toml: str = VALID_CARGO_TOML) -> Path:
    (root / "LICENSE-APACHE").write_bytes(SAMPLE_LICENSE)
    (root / "NOTICE").write_bytes(SAMPLE_NOTICE)
    crate_dir = root / crate_rel
    crate_dir.mkdir(parents=True, exist_ok=True)
    (crate_dir / "LICENSE-APACHE").write_bytes(SAMPLE_LICENSE)
    (crate_dir / "NOTICE").write_bytes(SAMPLE_NOTICE)
    (crate_dir / "src").mkdir(exist_ok=True)
    (crate_dir / "src/lib.rs").touch()
    group, _, role = crate_rel.removeprefix("crates/").partition("/")
    name = f"fraktor-{group}" if role in ("", "bundle") else f"fraktor-{group}-{role}"
    (crate_dir / "Cargo.toml").write_text(cargo_toml.replace("fraktor-sample", name), encoding="utf-8")
    return crate_dir


class CheckCratePackagingTests(unittest.TestCase):
    def setUp(self) -> None:
        # The sample repositories do not hold the crates of the pinned names.
        self.pin({})
        # Without this, a sample run in CI would write annotations into the real job.
        patcher = mock.patch.dict(os.environ, {"GITHUB_ACTIONS": ""})
        patcher.start()
        self.addCleanup(patcher.stop)

    def pin(self, names: dict[str, str]) -> None:
        patcher = mock.patch.object(check_crate_packaging, "PINNED_PACKAGE_NAMES", names)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_valid_crate_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual(violations, [])
            self.assertEqual(check_crate_packaging.main(["--root", str(root), "crates/sample/bundle"]), 0)

    def test_missing_license_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (crate_dir / "LICENSE-APACHE").unlink()
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].code, "missing-file")
            self.assertIn("LICENSE-APACHE", violations[0].message)
            self.assertEqual(check_crate_packaging.main(["--root", str(root), "crates/sample/bundle"]), 1)

    def test_missing_notice_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (crate_dir / "NOTICE").unlink()
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].code, "missing-file")
            self.assertIn("NOTICE", violations[0].message)

    def test_symlink_license_and_notice_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            for name in ("LICENSE-APACHE", "NOTICE"):
                target = crate_dir / name
                target.unlink()
                os.symlink(root / name, target)
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual([v.code for v in violations], ["symlink-not-allowed", "symlink-not-allowed"])

    def test_drifted_bytes_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (crate_dir / "LICENSE-APACHE").write_bytes(SAMPLE_LICENSE + b"\n")
            (crate_dir / "NOTICE").write_bytes(SAMPLE_NOTICE.replace(b"Pekko", b"Drift"))
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual([v.code for v in violations], ["drifted-file", "drifted-file"])

    def original_crate_violations(
        self,
        notice: bytes,
        listed: bool = True,
        evidence: str = "",
        root_notice: bytes = MIXED_NOTICE,
    ) -> list[tuple]:
        """The violations of a crate with `notice`, below a root `NOTICE` that names an upstream too."""
        crate_rel = "crates/sample/bundle"
        rows = (crate_rel,) if listed else ()
        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.object(check_crate_packaging, "ORIGINAL_NOTICE_CRATES", rows),
        ):
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (root / "NOTICE").write_bytes(root_notice)
            (crate_dir / "NOTICE").write_bytes(notice)
            if evidence:
                table = root / check_crate_packaging.ORIGINAL_EVIDENCE
                table.parent.mkdir(parents=True)
                table.write_text(f"path\tsha256\n{evidence}\t0\n", encoding="utf-8")
            violations = check_crate_packaging.check_all(root, (crate_rel,))
            return [(violation.code, violation.message) for violation in violations]

    def test_original_only_crate_holds_the_first_paragraph_of_the_root_notice(self) -> None:
        reviewed = "crates/sample/bundle/src/lib.rs"
        self.assertEqual(self.original_crate_violations(ORIGINAL_NOTICE, evidence=reviewed), [])
        drifted = ("drifted-file", "NOTICE is not byte-identical to the first paragraph of repository root NOTICE")
        self.assertEqual(self.original_crate_violations(MIXED_NOTICE, evidence=reviewed), [drifted])

    def test_original_only_crate_preserves_crlf_line_endings(self) -> None:
        reviewed = "crates/sample/bundle/src/lib.rs"
        crlf_root = MIXED_NOTICE.replace(b"\n", b"\r\n")
        crlf_original = ORIGINAL_NOTICE.replace(b"\n", b"\r\n")
        self.assertEqual(check_crate_packaging.original_notice(crlf_root), crlf_original)
        self.assertEqual(
            self.original_crate_violations(crlf_original, evidence=reviewed, root_notice=crlf_root),
            [],
        )
        drifted = ("drifted-file", "NOTICE is not byte-identical to the first paragraph of repository root NOTICE")
        self.assertEqual(
            self.original_crate_violations(ORIGINAL_NOTICE, evidence=reviewed, root_notice=crlf_root),
            [drifted],
        )

    def test_unlisted_crate_with_the_original_notice_rejected(self) -> None:
        drifted = ("drifted-file", "NOTICE is not byte-identical to repository root NOTICE")
        self.assertEqual(self.original_crate_violations(ORIGINAL_NOTICE, listed=False), [drifted])
        self.assertEqual(self.original_crate_violations(MIXED_NOTICE, listed=False), [])

    def test_original_only_crate_with_an_unreviewed_file_rejected(self) -> None:
        for evidence in ("", "crates/sample/bundle/src/other.rs"):
            with self.subTest(evidence=evidence):
                [(code, message)] = self.original_crate_violations(ORIGINAL_NOTICE, evidence=evidence)
                self.assertEqual(code, "unreviewed-original")
                self.assertIn("crates/sample/bundle/src/lib.rs has no row", message)

    def test_missing_qnt_exclude_rejected(self) -> None:
        cargo_without_exclude = """[package]
name = "fraktor-sample"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, cargo_toml=cargo_without_exclude)
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].code, "missing-qnt-exclude")

    def test_exclude_without_qnt_pattern_rejected(self) -> None:
        cargo_other_exclude = """[package]
name = "fraktor-sample"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
exclude = ["*.tmp"]
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, cargo_toml=cargo_other_exclude)
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].code, "missing-qnt-exclude")
            self.assertIn("**/*.qnt", violations[0].message)

    def test_missing_crate_directory_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            violations = check_crate_packaging.check_all(root, ("crates/does-not-exist",))
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].code, "missing-crate")

    def test_missing_root_license_returns_exit_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            (root / "LICENSE-APACHE").unlink()
            self.assertEqual(check_crate_packaging.main(["--root", str(root), "crates/sample/bundle"]), 2)

    def test_root_license_placeholder_rejected(self) -> None:
        placeholder_license = SAMPLE_LICENSE + b"   Copyright [yyyy] [name of copyright owner]\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (root / "LICENSE-APACHE").write_bytes(placeholder_license)
            (crate_dir / "LICENSE-APACHE").write_bytes(placeholder_license)
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual([v.code for v in violations], ["placeholder-copyright", "placeholder-copyright"])

    def test_root_license_missing_terms_end_marker_rejected(self) -> None:
        truncated_license = b"Apache License\nVersion 2.0, January 2004\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = _write_repo(root)
            (root / "LICENSE-APACHE").write_bytes(truncated_license)
            (crate_dir / "LICENSE-APACHE").write_bytes(truncated_license)
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual([v.code for v in violations], ["invalid-root-license"])

    def test_include_overriding_exclude_rejected(self) -> None:
        cargo_with_include = """[package]
name = "fraktor-sample"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
include = ["**/*"]
exclude = ["**/*.qnt"]
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, cargo_toml=cargo_with_include)
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual([v.code for v in violations], ["include-overrides-exclude"])
            self.assertEqual(check_crate_packaging.main(["--root", str(root), "crates/sample/bundle"]), 1)

    def test_negated_exclude_pattern_rejected(self) -> None:
        cargo_with_negated_exclude = """[package]
name = "fraktor-sample"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
exclude = ["**/*.qnt", "!specs/keep.qnt"]
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, cargo_toml=cargo_with_negated_exclude)
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual([v.code for v in violations], ["negated-exclude-not-allowed"])
            self.assertEqual(check_crate_packaging.main(["--root", str(root), "crates/sample/bundle"]), 1)

    def test_dynamic_discovery_selects_only_crates_members(self) -> None:
        workspace_toml = """[workspace]
members = [
    "crates/beta/bundle",
    "crates/alpha/bundle",
    "examples",
    "tools/helper",
]
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, crate_rel="crates/alpha/bundle")
            _write_repo(root, crate_rel="crates/beta/bundle")
            _write_repo(root, crate_rel="examples")
            _write_repo(root, crate_rel="tools/helper")
            (root / "Cargo.toml").write_text(workspace_toml, encoding="utf-8")

            discovered = check_crate_packaging.discover_workspace_crates(root)
            self.assertEqual(discovered, ("crates/alpha/bundle", "crates/beta/bundle"))
            self.assertEqual(check_crate_packaging.check_all(root), [])
            self.assertEqual(check_crate_packaging.main(["--root", str(root)]), 0)

    def test_dynamic_discovery_catches_new_crate_missing_hygiene(self) -> None:
        workspace_toml = """[workspace]
members = [
    "crates/existing/bundle",
    "crates/stream/port",
]
"""
        new_crate_toml = """[package]
name = "fraktor-stream-port"
version = "0.0.0"
edition = "2021"
license = "Apache-2.0"
publish = false
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, crate_rel="crates/existing/bundle")
            new_crate = root / "crates" / "stream" / "port"
            (new_crate / "src").mkdir(parents=True)
            (new_crate / "src/lib.rs").touch()
            (new_crate / "Cargo.toml").write_text(new_crate_toml, encoding="utf-8")
            (root / "Cargo.toml").write_text(workspace_toml, encoding="utf-8")

            violations = check_crate_packaging.check_all(root)
            self.assertEqual(
                [(v.crate, v.code) for v in violations],
                [
                    ("crates/stream/port", "missing-file"),
                    ("crates/stream/port", "missing-file"),
                    ("crates/stream/port", "missing-qnt-exclude"),
                ],
            )
            self.assertEqual(check_crate_packaging.main(["--root", str(root)]), 1)

    def assert_layout(self, crates: dict[str, str], expected: list[tuple[str, str]]) -> list[str]:
        """Write `{crate directory: package name}`, compare the violations, and return their messages."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for crate_rel, name in crates.items():
                _write_repo(root, crate_rel, VALID_CARGO_TOML.replace("fraktor-sample", name))
            violations = check_crate_packaging.check_all(root, tuple(crates))
            self.assertEqual([(v.crate, v.code) for v in violations], expected)
            self.assertEqual(check_crate_packaging.main(["--root", str(root), *crates]), 1 if expected else 0)
            return [v.message for v in violations]

    def test_layout_accepts_bundle_and_role_crates(self) -> None:
        self.assert_layout(
            {
                "crates/foo/bundle": "fraktor-foo",
                "crates/foo/adaptor-tokio": "fraktor-foo-adaptor-tokio",
                "crates/distributed-data/domain": "fraktor-distributed-data-domain",
            },
            [],
        )

    def test_layout_rejects_the_one_level_coordination_crates(self) -> None:
        messages = self.assert_layout(
            {
                "crates/coordination": "fraktor-coordination",
                "crates/coordination-domain": "fraktor-coordination-domain",
            },
            [("crates/coordination", "crate-layout"), ("crates/coordination-domain", "crate-layout")],
        )
        self.assertIn("crates/coordination/Cargo.toml", messages[0])
        self.assertIn("crates/coordination-domain/Cargo.toml", messages[1])
        for message in messages:
            self.assertIn("crates/<group>/<role>/Cargo.toml", message)

    def test_layout_accepts_the_moved_coordination_crates(self) -> None:
        self.assert_layout(
            {
                "crates/coordination/bundle": "fraktor-coordination",
                "crates/coordination/domain": "fraktor-coordination-domain",
            },
            [],
        )

    def test_layout_rejects_three_levels(self) -> None:
        messages = self.assert_layout({"crates/a/b/c": "fraktor-a-b-c"}, [("crates/a/b/c", "crate-layout")])
        self.assertIn("crates/a/b/c/Cargo.toml", messages[0])

    def test_layout_rejects_package_names_of_another_path(self) -> None:
        for crate_rel, name, expected in (
            ("crates/foo/kernel", "fraktor-foo", "fraktor-foo-kernel"),
            ("crates/foo/bundle", "fraktor-foo-bundle", "fraktor-foo"),
            ("crates/baz/port", "fraktor-foo-port", "fraktor-baz-port"),
            ("crates/foo/port", "foo-port", "fraktor-foo-port"),
        ):
            with self.subTest(crate=crate_rel, name=name):
                messages = self.assert_layout({crate_rel: name}, [(crate_rel, "package-name-mismatch")])
                self.assertIn(repr(expected), messages[0])
                self.assertIn(repr(name), messages[0])

    def test_layout_judges_crates_that_are_no_workspace_members(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            _write_repo(root, "crates/stray")
            (root / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/sample/bundle"]\n', encoding="utf-8")
            violations = check_crate_packaging.check_all(root)
            self.assertEqual([(v.crate, v.code) for v in violations], [("crates/stray", "crate-layout")])

    def test_layout_reports_an_unreadable_manifest_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root, cargo_toml="[package\n")
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
            self.assertEqual([v.code for v in violations], ["invalid-manifest"])

    def test_pinned_path_accepts_its_pinned_name_only(self) -> None:
        self.pin({"crates/actor-testkit/bundle": "fraktor-testkit"})
        self.assert_layout({"crates/actor-testkit/bundle": "fraktor-testkit"}, [])
        messages = self.assert_layout(
            {"crates/actor-testkit/bundle": "fraktor-actor-testkit"},
            [("crates/actor-testkit/bundle", "package-name-mismatch")],
        )
        self.assertIn("'fraktor-testkit'", messages[0])

    def test_pinned_path_without_a_crate_rejected(self) -> None:
        self.pin({"crates/actor-testkit/bundle": "fraktor-testkit"})
        messages = self.assert_layout(
            {"crates/foo/bundle": "fraktor-foo"}, [("crates/actor-testkit/bundle", "stale-layout-row")]
        )
        self.assertIn("PINNED_PACKAGE_NAMES", messages[0])

    def test_every_role_of_the_list_accepted(self) -> None:
        roles = ("domain", "kernel", "port", "adaptor-tokio")
        self.assert_layout({f"crates/foo-typed/{role}": f"fraktor-foo-typed-{role}" for role in roles}, [])

    def test_other_roles_rejected(self) -> None:
        for crate_rel, name in (
            ("crates/foo/kernel-domain", "fraktor-foo-kernel-domain"),
            ("crates/foo/typed-domain", "fraktor-foo-typed-domain"),
            ("crates/foo/typed-kernel", "fraktor-foo-typed-kernel"),
            ("crates/foo/query", "fraktor-foo-query"),
            ("crates/foo/testkit", "fraktor-foo-testkit"),
            ("crates/foo/adaptor-domain", "fraktor-foo-adaptor-domain"),
            ("crates/foo-kernel/bundle", "fraktor-foo-kernel"),
        ):
            with self.subTest(crate=crate_rel):
                messages = self.assert_layout({crate_rel: name}, [(crate_rel, "crate-role")])
                self.assertIn(
                    f"{crate_rel}/Cargo.toml (package {name!r}): the role must be one of domain,", messages[0]
                )
                self.assertIn("adaptor-<name>, and neither the group nor <name> may end in a role", messages[0])

    def test_a_temporary_package_name_is_warned_about(self) -> None:
        path, name = "crates/foo-typed/kernel", "fraktor-foo-typed"
        self.pin({path: name, "crates/actor-testkit/bundle": "fraktor-testkit"})
        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(check_crate_packaging, "TEMPORARY_PACKAGE_NAMES", {path: "#1"}),
            mock.patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            self.assert_layout({path: name, "crates/actor-testkit/bundle": "fraktor-testkit"}, [])
        warnings = [line for line in err.getvalue().splitlines() if "temporary-package-name" in line]
        annotations = [line for line in out.getvalue().splitlines() if "temporary-package-name" in line]
        self.assertEqual(len(warnings), 1)
        self.assertTrue(warnings[0].startswith(f"warning[temporary-package-name]: {path}: still holds '{name}'"))
        self.assertIn("#1", warnings[0])
        self.assertEqual(len(annotations), 1)
        self.assertIn(f"title=temporary-package-name::{path}: ", annotations[0])

    def test_package_name_that_is_no_text_rejected(self) -> None:
        for name, found in (("name = 1", "1"), ("", "None")):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                _write_repo(root, cargo_toml=VALID_CARGO_TOML.replace('name = "fraktor-sample"', name))
                violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
                self.assertEqual([v.code for v in violations], ["package-name-mismatch"])
                self.assertIn(f"'fraktor-sample', found {found}:", violations[0].message)

    def test_no_verdict_is_no_pass(self) -> None:
        accepted = {"code": None, "expected": None}
        report = {"verdicts": [accepted], "stale_pinned": []}
        for case, returncode, stdout, reason in (
            ("the command fails", 1, "", "no verdict today"),
            ("no JSON", 0, "", "no layout report"),
            ("a verdict is missing", 0, json.dumps({**report, "verdicts": []}), "1 known verdicts"),
            ("a verdict too many", 0, json.dumps({**report, "verdicts": [accepted] * 2}), "1 known verdicts"),
            ("an unknown code", 0, json.dumps({**report, "verdicts": [{"code": "ok"}]}), "1 known verdicts"),
            ("no stale rows", 0, json.dumps({**report, "stale_pinned": None}), "1 known verdicts"),
            ("no key for the stale rows", 0, json.dumps({"verdicts": [accepted]}), "stale_pinned"),
        ):
            completed = subprocess.CompletedProcess([], returncode, stdout, "no verdict today")
            err = io.StringIO()
            with (
                self.subTest(case=case),
                tempfile.TemporaryDirectory() as tmp,
                mock.patch.object(check_crate_packaging.subprocess, "run", return_value=completed),
                contextlib.redirect_stderr(err),
            ):
                _write_repo(Path(tmp))
                self.assertEqual(check_crate_packaging.main(["--root", tmp, "crates/sample/bundle"]), 2)
                self.assertIn(reason, err.getvalue())

    def test_the_verdict_of_the_command_decides(self) -> None:
        # The tree is a good one, so only the answer of the command can reject it.
        report = {"verdicts": [{"code": "crate-role", "expected": None}], "stale_pinned": []}
        completed = subprocess.CompletedProcess([], 0, json.dumps(report), "")
        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.object(check_crate_packaging.subprocess, "run", return_value=completed) as run,
        ):
            root = Path(tmp)
            _write_repo(root)
            violations = check_crate_packaging.check_all(root, ("crates/sample/bundle",))
        self.assertEqual([v.code for v in violations], ["crate-role"])
        self.assertEqual(run.call_args.args[0][-1], "crate-layout")

    def test_dynamic_discovery_missing_workspace_manifest_returns_exit_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            self.assertEqual(check_crate_packaging.main(["--root", str(root)]), 2)

    def test_dynamic_discovery_empty_crates_members_returns_exit_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_repo(root)
            (root / "Cargo.toml").write_text('[workspace]\nmembers = ["examples"]\n', encoding="utf-8")
            self.assertEqual(check_crate_packaging.main(["--root", str(root)]), 2)


class RepositoryLayoutTests(unittest.TestCase):
    def test_repository_crates_follow_the_layout(self) -> None:
        self.assertEqual(check_crate_packaging.layout_violations(check_crate_packaging.ROOT), [])

    def test_original_only_crates_hold_the_notice_of_the_project(self) -> None:
        root = check_crate_packaging.ROOT
        root_files = check_crate_packaging.load_root_files(root)
        for crate_rel in check_crate_packaging.ORIGINAL_NOTICE_CRATES:
            with self.subTest(crate=crate_rel):
                self.assertEqual(check_crate_packaging.check_crate(root, crate_rel, root_files), [])
                notice = (root / crate_rel / "NOTICE").read_text(encoding="utf-8")
                self.assertIn("IDEO PLUS LLC", notice)
                self.assertIn("The Fraktor Project Authors", notice)
                self.assertNotIn("Pekko", notice)

    def test_every_temporary_package_name_is_pinned(self) -> None:
        pinned = set(check_crate_packaging.PINNED_PACKAGE_NAMES)
        self.assertLessEqual(set(check_crate_packaging.TEMPORARY_PACKAGE_NAMES), pinned)
        permanent = {"crates/actor-testkit/bundle", "crates/actor-testkit-typed/bundle"}
        self.assertEqual(pinned - set(check_crate_packaging.TEMPORARY_PACKAGE_NAMES), permanent)


if __name__ == "__main__":
    unittest.main()
