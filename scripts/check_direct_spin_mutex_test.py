#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/check_direct_spin_mutex.py (#1979)."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

import check_direct_spin_mutex as checker  # noqa: E402

KERNEL = "crates/fraktor-actor-kernel/src"


class DirectSpinMutexScannerTest(unittest.TestCase):
    def test_counts_qualified_and_module_paths(self) -> None:
        src = (
            "struct A(spin::Mutex<u32>);\n"
            "struct B(::spin::Mutex<u32>);\n"
            "struct C(spin::mutex::Mutex<u32>);\n"
            "type G<'a> = spin::MutexGuard<'a, u32>;\n"
        )
        occurrences, _ = checker.count_direct_spin_mutex(src)
        self.assertEqual([occ.line for occ in occurrences], [1, 2, 3, 4])

    def test_counts_split_imports_with_aliases_and_globs(self) -> None:
        src = (
            "use spin::{\n"
            "  mutex::{Mutex as Lock, MutexGuard},\n"
            "  Once,\n"
            "};\n"
            "struct A(Lock<u32>, Once<u32>);\n"
            "fn f<'a>(_g: MutexGuard<'a, u32>) {}\n"
        )
        occurrences, _ = checker.count_direct_spin_mutex(src)
        self.assertEqual([occ.line for occ in occurrences], [5, 6])

    def test_counts_glob_and_module_alias_imports(self) -> None:
        src = (
            "use spin::*;\n"
            "use spin::mutex as sm;\n"
            "use spin as sp;\n"
            "let _a = Mutex::new(1);\n"
            "let _b = sm::Mutex::new(2);\n"
            "let _c = sp::Mutex::new(3);\n"
            "let _d = mutex::Mutex::new(4);\n"
            "type G<'a> = mutex::MutexGuard<'a, u32>;\n"
        )
        occurrences, _ = checker.count_direct_spin_mutex(src)
        self.assertEqual([occ.line for occ in occurrences], [4, 5, 6, 7, 8])

    def test_counts_paths_with_comments_spaces_and_newlines_around_colons(self) -> None:
        src = (
            "struct A(spin /* comment */ :: Mutex<u32>);\n"
            "struct B(\n"
            "  spin::\n"
            "    Mutex<u32>\n"
            ");\n"
            "struct C(other :: spin :: Mutex<u32>);\n"
            "struct D(:: spin :: mutex :: MutexGuard<'static, u32>);\n"
            "impl Local for ::spin::Mutex<u32> {}\n"
            "fn ret() -> ::spin::Mutex<u32> { return ::spin::Mutex::new(0); }\n"
        )
        occurrences, _ = checker.count_direct_spin_mutex(src)
        self.assertEqual([occ.line for occ in occurrences], [1, 3, 7, 8, 9, 9])

    def test_sibling_module_imports_do_not_leak_across_scopes(self) -> None:
        src = (
            "pub mod api {\n"
            "  pub use spin::*;\n"
            "  fn inside() { let _ = mutex::Mutex::new(1); }\n"
            "}\n"
            "pub mod other {\n"
            "  pub mod mutex { pub struct Mutex<T>(pub T); }\n"
            "  pub struct B(pub mutex::Mutex<()>);\n"
            "  pub struct C(pub Mutex<()>);\n"
            "}\n"
        )
        occurrences, _ = checker.count_direct_spin_mutex(src)
        self.assertEqual([occ.line for occ in occurrences], [3])

    def test_ignores_non_spin_mutex_once_comments_and_strings(self) -> None:
        src = (
            "use std::sync::Mutex;\n"
            "struct A(Mutex<u32>);\n"
            "struct B(critical_section::Mutex<u32>);\n"
            "struct C(spin::Once<u32>);\n"
            "// spin::Mutex::new(1)\n"
            "/* outer /* spin::Mutex::new(2) */ spin::Mutex::new(3) */\n"
            'const S1: &str = "spin::Mutex::new(4)";\n'
            'const S2: &str = r#"spin::Mutex::new(5)"#;\n'
        )
        occurrences, _ = checker.count_direct_spin_mutex(src)
        self.assertEqual(occurrences, [])

    def test_second_copy_of_excluded_line_is_counted(self) -> None:
        src = "static X: spin::Mutex<u32> = spin::Mutex::new(0);\nstatic X: spin::Mutex<u32> = spin::Mutex::new(0);\n"
        excluded = Counter({"static X: spin::Mutex<u32> = spin::Mutex::new(0);": 1})
        occurrences, unmatched = checker.count_direct_spin_mutex(src, excluded)
        self.assertEqual(unmatched, Counter())
        self.assertEqual([occ.line for occ in occurrences], [2, 2])


class DirectSpinMutexGateTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.repo = Path(temporary.name) / "repo"
        self.repo.mkdir()
        self.write(f"{KERNEL}/lib.rs", "pub fn ok() {}\n")
        self.write(f"{KERNEL}/existing.rs", "pub struct Hold(spin::Mutex<u32>);\n")
        self.write(f"{KERNEL}/existing_test.rs", "use spin::Mutex;\nfn t() { let _ = Mutex::new(1); }\n")
        self.write(
            "scripts/direct-spin-mutex-baseline.json",
            json.dumps({"files": {f"{KERNEL}/existing.rs": 1}}, indent=2) + "\n",
        )
        self.write(
            "scripts/direct-spin-mutex-exclusions.json",
            json.dumps({"notice": checker.REQUIRED_NOTICE, "entries": []}, indent=2) + "\n",
        )
        self.git("init", "-q", "-b", "main")
        self.commit("base")

    def write(self, rel: str, content: str) -> Path:
        path = self.repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def git(self, *args: str) -> None:
        subprocess.run(
            ["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", *args],
            cwd=self.repo,
            check=True,
            capture_output=True,
        )

    def commit(self, msg: str) -> None:
        self.git("add", "-A")
        self.git("commit", "-qm", msg)

    def run_check(self, base: str | None = "main") -> tuple[list[str], list[str], dict[str, int]]:
        return checker.check_repository(
            self.repo,
            self.repo / "scripts/direct-spin-mutex-baseline.json",
            self.repo / "scripts/direct-spin-mutex-exclusions.json",
            base_ref=base,
        )

    def test_clean_baseline_passes_and_ignores_test_files(self) -> None:
        errors, notices, counts = self.run_check()
        self.assertEqual(errors, [])
        self.assertEqual(notices, [])
        self.assertEqual(counts[f"{KERNEL}/existing.rs"], 1)
        self.assertNotIn(f"{KERNEL}/existing_test.rs", counts)

    # Negative control (a): adding 1 direct spin::Mutex in a new file fails.
    def test_negative_control_new_file_with_direct_spin_mutex_fails(self) -> None:
        self.write(f"{KERNEL}/brand_new.rs", "pub struct NewLock(spin::Mutex<u32>);\n")
        errors, _, _ = self.run_check()
        self.assertEqual(len(errors), 1)
        self.assertIn("brand_new.rs", errors[0])
        self.assertIn("LockCell", errors[0])

    # Negative control (b): exceeding baseline in an existing file fails.
    def test_negative_control_existing_file_exceeding_baseline_fails(self) -> None:
        self.write(f"{KERNEL}/existing.rs", "pub struct Hold(spin::Mutex<u32>);\npub struct Extra(spin::Mutex<u32>);\n")
        errors, _, _ = self.run_check()
        self.assertEqual(len(errors), 1)
        self.assertIn("existing.rs", errors[0])
        self.assertIn("基準 1 件", errors[0])
        self.assertIn("LockCell", errors[0])

    # Negative control (c): adding an unapproved exclusion entry fails.
    def test_negative_control_unapproved_exclusion_entry_fails(self) -> None:
        unapproved = {
            "notice": checker.REQUIRED_NOTICE,
            "entries": [
                {
                    "id": "sneaky-bypass",
                    "category": "deferred",
                    "reason": "unauthorized",
                    "issue": None,
                    "locations": [{"path": f"{KERNEL}/existing.rs", "lines": ["pub struct Hold(spin::Mutex<u32>);"]}],
                }
            ],
        }
        self.write("scripts/direct-spin-mutex-exclusions.json", json.dumps(unapproved, indent=2) + "\n")
        errors, _, _ = self.run_check()
        self.assertTrue(any("未承認の除外項目" in err and "オーナーの許可" in err for err in errors), errors)

    def test_widening_approved_exclusion_entry_fails(self) -> None:
        real_exclusions = json.loads((REPO / "scripts/direct-spin-mutex-exclusions.json").read_text(encoding="utf-8"))
        real_exclusions["entries"][0]["locations"][0]["lines"].append("extra: spin::Mutex<()>,")
        path = self.write("scripts/direct-spin-mutex-exclusions.json", json.dumps(real_exclusions, indent=2) + "\n")
        _, errors = checker.load_and_validate_exclusions(path)
        self.assertTrue(any("未承認の除外項目" in err for err in errors), errors)

    def test_missing_owner_notice_fails(self) -> None:
        path = self.write(
            "scripts/direct-spin-mutex-exclusions.json",
            json.dumps({"notice": "no notice", "entries": []}, indent=2) + "\n",
        )
        _, errors = checker.load_and_validate_exclusions(path)
        self.assertTrue(any(checker.REQUIRED_NOTICE in err for err in errors), errors)

    def test_raising_baseline_against_base_fails(self) -> None:
        self.write(
            "scripts/direct-spin-mutex-baseline.json",
            json.dumps({"files": {f"{KERNEL}/existing.rs": 2}}, indent=2) + "\n",
        )
        errors, _, _ = self.run_check()
        self.assertTrue(any("上げられません" in err for err in errors), errors)

    def test_lowering_count_below_baseline_notifies_and_update_lowers(self) -> None:
        self.write(f"{KERNEL}/existing.rs", "pub struct Hold;\n")
        errors, notices, counts = self.run_check()
        self.assertEqual(errors, [])
        self.assertEqual(len(notices), 1)
        self.assertIn("引き下げてください", notices[0])

        baseline_path = self.repo / "scripts/direct-spin-mutex-baseline.json"
        self.assertTrue(checker.update_baseline_lower_only(baseline_path, counts))
        updated = checker.load_baseline(baseline_path)
        self.assertEqual(updated, {})

    def test_count_lowered_at_base_cannot_grow_back_to_stale_baseline(self) -> None:
        self.write(f"{KERNEL}/existing.rs", "pub struct Hold;\n")
        self.commit("migrated without lowering baseline")
        self.git("checkout", "-q", "-b", "topic")
        self.write(f"{KERNEL}/existing.rs", "pub struct Hold(spin::Mutex<u32>);\n")
        errors, _, _ = self.run_check(base="main")
        self.assertEqual(len(errors), 1)
        self.assertIn("基準 0 件", errors[0])

    def test_effective_limit_short_circuits_zero_baseline_without_git_show(self) -> None:
        with mock.patch.object(checker, "_git_show_text", wraps=checker._git_show_text) as show_mock:
            errors, _, _ = self.run_check(base="main")
        self.assertEqual(errors, [])
        shown_paths = [call.args[2] for call in show_mock.call_args_list]
        self.assertIn("scripts/direct-spin-mutex-baseline.json", shown_paths)
        self.assertIn(f"{KERNEL}/existing.rs", shown_paths)
        self.assertNotIn(f"{KERNEL}/lib.rs", shown_paths)

    def test_real_repository_passes_with_one_approved_exclusion(self) -> None:
        exclusions_raw = json.loads((REPO / "scripts/direct-spin-mutex-exclusions.json").read_text(encoding="utf-8"))
        self.assertIn(checker.REQUIRED_NOTICE, exclusions_raw["notice"])
        self.assertEqual(len(exclusions_raw["entries"]), 1)
        errors, _, counts = checker.check_repository(
            REPO, REPO / checker.DEFAULT_BASELINE_REL, REPO / checker.DEFAULT_EXCLUSIONS_REL, base_ref=None
        )
        self.assertEqual(errors, [])
        self.assertGreater(len(counts), 0)
        for subdir in ("actor", "bytes", "collections", "text", "timing"):
            prefix = f"{KERNEL}/kernel/{subdir}/"
            self.assertTrue(any(path.startswith(prefix) for path in counts), f"expected scanned files under {prefix}")


if __name__ == "__main__":
    unittest.main()
