#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/check_lean_kernel_targets.py (#3844)."""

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
import check_lean_kernel_targets  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
LOCK = "scripts/lean-kernel-targets-baseline.json"
KERNEL = "crates/actor/kernel"
DEBT_SOURCE = f"{KERNEL}/src/kernel/ask_start.rs"
RUNTIME_SOURCE = f"{KERNEL}/src/kernel/timer_floor.rs"
NEW_SOURCE = f"{KERNEL}/src/kernel/new_value.rs"
DOMAIN_SOURCE = "crates/actor/domain/src/ask_start.rs"


def target(*rust_paths: str, crate_dir: str | None = None, cargo_args: list[str] | None = None) -> dict:
    extract = None if crate_dir is None else {"crate_dir": crate_dir, "cargo_args": cargo_args or ["--lib"]}
    return {"rust_paths": list(rust_paths), "lean_paths": [], "axioms_file": None, "extract": extract}


def row(name: str, *sources: str, **fields: object) -> dict:
    return {"target": name, "sources": sorted(sources), "issue": "#3844", "reason": "Stated reason.", **fields}


class LeanKernelTargetsTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        environment = mock.patch.dict(os.environ)
        environment.start()
        self.addCleanup(environment.stop)
        for name in ("GITHUB_ACTIONS", "GITHUB_EVENT_NAME", "MBT_BASE_SHA"):
            os.environ.pop(name, None)
        for source in (DEBT_SOURCE, RUNTIME_SOURCE, NEW_SOURCE, DOMAIN_SOURCE):
            self.write(source, f"// {source}\n")
        self.debt = [row("AskStart", KERNEL, DEBT_SOURCE)]
        self.exceptions = [row("TimerFloor", KERNEL, RUNTIME_SOURCE)]
        self.save_lock()
        self.save_target("AskStart", target(DEBT_SOURCE, crate_dir=KERNEL))
        self.save_target("TimerFloor", target(RUNTIME_SOURCE, crate_dir=KERNEL))
        self.save_target("PoolDrain", target(DOMAIN_SOURCE, crate_dir="crates/actor/domain"))

    def write(self, rel: str, text: str) -> None:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def save_target(self, name: str, body: dict) -> None:
        self.write(f"tools/lean/targets/{name}.json", json.dumps(body))

    def save_lock(self) -> None:
        self.write(LOCK, json.dumps({"exceptions": self.exceptions, "migration_debt": self.debt}))

    def git(self, *args: str) -> None:
        identity = ["-c", "user.name=Test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"]
        subprocess.run(["git", *identity, *args], cwd=self.root, check=True, capture_output=True)

    def commit_base(self) -> None:
        self.git("init", "-q")
        self.git("add", ".")
        self.git("commit", "-q", "-m", "base")

    def run_main(self, *extra_args: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = check_lean_kernel_targets.main(["--root", str(self.root), *extra_args])
        return code, out.getvalue(), err.getvalue()

    def assert_fails(self, *needles: str, args: tuple[str, ...] = ()) -> None:
        code, out, err = self.run_main(*args)
        self.assertEqual(code, 1, out + err)
        for needle in needles:
            self.assertIn(needle, err)

    def test_real_repository_has_no_violations(self) -> None:
        errors, warnings = check_lean_kernel_targets.check_all(ROOT)
        self.assertEqual(errors, [])
        lock = json.loads((ROOT / LOCK).read_text(encoding="utf-8"))
        warned = [warning.file for warning in warnings if warning.rule == "lean-kernel-target"]
        self.assertEqual(warned, [f"tools/lean/targets/{entry['target']}.json" for entry in lock["migration_debt"]])

    def test_listed_debt_warns_per_row_and_exceptions_stay_quiet(self) -> None:
        self.save_target("DnsTtl", target(NEW_SOURCE))
        self.debt.append(row("DnsTtl", NEW_SOURCE))
        self.save_lock()
        code, out, err = self.run_main()
        self.assertEqual(code, 0, err)
        lines = err.splitlines()
        self.assertEqual(len(lines), 2)
        self.assertTrue(lines[0].startswith("warning[lean-kernel-target]: tools/lean/targets/AskStart.json: "))
        self.assertIn(DEBT_SOURCE, lines[0])
        self.assertTrue(lines[1].startswith("warning[lean-kernel-target]: tools/lean/targets/DnsTtl.json: "))
        self.assertNotIn("::warning", out)

    def test_github_actions_gets_one_annotation_per_debt_row(self) -> None:
        os.environ["GITHUB_ACTIONS"] = "true"
        code, out, err = self.run_main()
        self.assertEqual(code, 0, err)
        annotations = [line for line in out.splitlines() if line.startswith("::warning ")]
        self.assertEqual(len(annotations), 1)
        self.assertTrue(
            annotations[0].startswith("::warning file=tools/lean/targets/AskStart.json,title=lean-kernel-target::")
        )

    def test_new_kernel_target_fails(self) -> None:
        self.save_target("NewValue", target(NEW_SOURCE, crate_dir=KERNEL))
        self.assert_fails(
            f"tools/lean/targets/NewValue.json: unapproved kernel source {NEW_SOURCE}",
            f"tools/lean/targets/NewValue.json: unapproved kernel source {KERNEL}\n",
            "crates/<group>/domain",
        )

    def test_new_kernel_source_of_a_listed_target_fails(self) -> None:
        self.save_target("TimerFloor", target(RUNTIME_SOURCE, NEW_SOURCE, crate_dir=KERNEL))
        self.assert_fails(f"tools/lean/targets/TimerFloor.json: unapproved kernel source {NEW_SOURCE}")

    def test_every_way_to_name_a_kernel_source_is_seen(self) -> None:
        cases = {
            "glob over the group": (target("crates/actor/*"), "crates/actor/*"),
            "glob over the groups": (target("crates/*/kernel/src/*"), "crates/*/kernel/src/*"),
            "crate_dir alone": (target(DOMAIN_SOURCE, crate_dir=f"./{KERNEL}/"), KERNEL),
            "crate_dir through a sibling": (target(crate_dir="crates/actor/domain/../kernel"), KERNEL),
            "package of another crate_dir": (
                target(DOMAIN_SOURCE, crate_dir="crates/actor/domain", cargo_args=["-p", "fraktor-actor-kernel"]),
                KERNEL,
            ),
            "package in one argument": (
                target(crate_dir="crates/actor/domain", cargo_args=["--package=fraktor-actor-typed-kernel"]),
                "crates/actor-typed/kernel",
            ),
            "manifest-path relative to crate_dir": (
                target(
                    DOMAIN_SOURCE,
                    crate_dir="crates/actor/domain",
                    cargo_args=["--manifest-path", "../kernel/Cargo.toml"],
                ),
                KERNEL,
            ),
            "manifest-path= from repo root": (
                target(crate_dir=".", cargo_args=["--manifest-path=crates/actor-typed/kernel/Cargo.toml"]),
                "crates/actor-typed/kernel",
            ),
            "manifest-path absolute": (
                target(
                    DOMAIN_SOURCE,
                    crate_dir="crates/actor/domain",
                    cargo_args=["--manifest-path=/repo/crates/remote/kernel/Cargo.toml"],
                ),
                "crates/remote/kernel",
            ),
        }
        for label, (body, source) in cases.items():
            with self.subTest(label):
                self.save_target("NewValue", body)
                self.assert_fails(f"tools/lean/targets/NewValue.json: unapproved kernel source {source}\n")

    def test_sources_outside_the_kernels_need_no_row(self) -> None:
        body = target(
            "crates/actor/domain/*",
            "crates/actor/kernel-notes.md",
            "crates/x/domain/src/kernel/a.rs",
            "tools/kernel/*",
            crate_dir="crates/actor/domain",
            cargo_args=["--manifest-path", "../domain/Cargo.toml"],
        )
        self.save_target("NewValue", body)
        code, _, err = self.run_main()
        self.assertEqual(code, 0, err)

    def test_migrated_target_with_its_row_left_fails(self) -> None:
        self.save_target("AskStart", target(DOMAIN_SOURCE, crate_dir="crates/actor/domain"))
        self.assert_fails(
            f"{LOCK}: migration_debt row AskStart lists {DEBT_SOURCE}, which the target no longer names",
            f"{LOCK}: migration_debt row AskStart lists {KERNEL}, which the target no longer names",
        )

    def test_deleted_target_with_its_row_left_fails(self) -> None:
        for name, rows in (("AskStart", "migration_debt"), ("TimerFloor", "exceptions")):
            with self.subTest(name):
                path = self.root / f"tools/lean/targets/{name}.json"
                body = path.read_text(encoding="utf-8")
                path.unlink()
                self.assert_fails(f"{LOCK}: {rows} row {name} lists {KERNEL}, which the target no longer names")
                path.write_text(body, encoding="utf-8")

    def test_migrated_target_without_its_row_passes_against_the_base(self) -> None:
        self.commit_base()
        self.save_target("AskStart", target(DOMAIN_SOURCE, crate_dir="crates/actor/domain"))
        self.debt = []
        self.save_lock()
        code, _, err = self.run_main("--base", "HEAD")
        self.assertEqual(code, 0, err)
        self.assertIn("warning[empty-lean-kernel-debt]", err)

    def test_new_debt_row_fails_against_the_base(self) -> None:
        self.commit_base()
        self.save_target("NewValue", target(NEW_SOURCE))
        self.debt.append(row("NewValue", NEW_SOURCE))
        self.save_lock()
        self.assert_fails(
            f"{LOCK}: added migration_debt source {NEW_SOURCE} of NewValue; the list is strictly non-increasing",
            args=("--base", "HEAD"),
        )

    def test_new_debt_source_of_a_listed_target_fails_against_the_base(self) -> None:
        self.commit_base()
        self.save_target("AskStart", target(DEBT_SOURCE, NEW_SOURCE, crate_dir=KERNEL))
        self.debt = [row("AskStart", KERNEL, DEBT_SOURCE, NEW_SOURCE)]
        self.save_lock()
        self.assert_fails(f"added migration_debt source {NEW_SOURCE} of AskStart", args=("--base", "HEAD"))

    def test_renamed_kernel_file_may_rename_its_debt_source(self) -> None:
        self.commit_base()
        moved = f"{KERNEL}/src/kernel/pattern/ask_start.rs"
        (self.root / moved).parent.mkdir(parents=True)
        (self.root / DEBT_SOURCE).rename(self.root / moved)
        self.save_target("AskStart", target(moved, crate_dir=KERNEL))
        self.debt = [row("AskStart", KERNEL, moved)]
        self.save_lock()
        code, _, err = self.run_main("--base", "HEAD")
        self.assertEqual(code, 0, err)

    def test_renamed_kernel_file_backs_no_new_target(self) -> None:
        self.commit_base()
        moved = f"{KERNEL}/src/kernel/pattern/ask_start.rs"
        (self.root / moved).parent.mkdir(parents=True)
        (self.root / DEBT_SOURCE).rename(self.root / moved)
        self.save_target("AskStart", target(moved, crate_dir=KERNEL))
        self.save_target("NewValue", target(moved))
        self.debt = [row("AskStart", KERNEL, moved), row("NewValue", moved)]
        self.save_lock()
        self.assert_fails(f"added migration_debt source {moved} of NewValue", args=("--base", "HEAD"))

    def test_new_exception_with_a_reason_passes_and_is_shown_for_review(self) -> None:
        self.commit_base()
        self.save_target("NewValue", target(NEW_SOURCE))
        self.exceptions.insert(0, row("NewValue", NEW_SOURCE))
        self.save_lock()
        code, _, err = self.run_main("--base", "HEAD")
        self.assertEqual(code, 0, err)
        self.assertIn(f"warning[new-lean-kernel-exception]: tools/lean/targets/NewValue.json: {NEW_SOURCE}", err)

    def test_base_without_the_lock_accepts_the_first_rows(self) -> None:
        (self.root / LOCK).unlink()
        self.commit_base()
        self.save_lock()
        code, _, err = self.run_main("--base", "HEAD")
        self.assertEqual(code, 0, err)
        self.assertNotIn("new-lean-kernel-exception", err)

    def test_unreadable_base_fails(self) -> None:
        self.commit_base()
        for base in ("", "no-such-revision"):
            with self.subTest(base):
                self.assert_fails(f"cannot read git base {base!r}", args=("--base", base))

    def test_missing_lock_fails(self) -> None:
        (self.root / LOCK).unlink()
        self.assert_fails(f"{LOCK}: cannot read the list")

    def test_malformed_rows_fail_and_name_the_fault(self) -> None:
        good = row("AskStart", KERNEL, DEBT_SOURCE)
        cases = {
            "expected the keys": {**good, "waiver": True},
            "reason must be a non-empty string": {**good, "reason": "  "},
            "issue must be": {**good, "issue": "3844"},
            "sources must be a sorted list": {**good, "sources": [DEBT_SOURCE, KERNEL]},
            "sources must be a sorted list ": {**good, "sources": []},
            "target must be a non-empty string": {**good, "target": ""},
        }
        for needle, bad in cases.items():
            with self.subTest(needle):
                self.debt = [bad]
                self.save_lock()
                self.assert_fails(f"{LOCK}: ", needle.strip())

    def test_row_order_and_repeated_sources_fail(self) -> None:
        for debt, needle in (
            ([row("AskStart", KERNEL), row("AskStart", DEBT_SOURCE)], "migration_debt targets must be sorted"),
            ([row("TimerFloor", KERNEL)], f"TimerFloor lists {KERNEL} in exceptions and in migration_debt"),
        ):
            with self.subTest(needle):
                self.debt = debt
                self.save_lock()
                self.assert_fails(needle)

    def test_malformed_lock_or_target_fails(self) -> None:
        for text in ("[]", "{", '{"exceptions": [], "migration_debt": {}}', '{"exceptions": []}'):
            with self.subTest(text):
                self.write(LOCK, text)
                self.assert_fails(f"{LOCK}: ")
        self.save_lock()
        self.write("tools/lean/targets/Broken.json", "{")
        self.assert_fails("tools/lean/targets: cannot read targets")


if __name__ == "__main__":
    unittest.main()
