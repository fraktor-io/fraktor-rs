#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/quint_lean_inventory.py."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

import quint_lean_inventory as qli  # noqa: E402

VALID_DOC = """# Coverage

## Quint → Lean 対応表

| .qnt | 種別 | 項目名 | 状態 | Lean 定理 / Rust 対象 | 追跡 / 根拠 |
|---|---|---|---|---|---|
| `crates/demo/specs/sample.qnt` | `val` | `invOk` | L | `tools/lean/Demo/Proofs.lean::inv_ok` | Aeneas 証明 |
| `crates/demo/specs/sample.qnt` | `action` | `stepOne` | P | `crates/demo/src/lib.rs` | #1702 |
| `crates/demo/specs/sample.qnt` | `action` | `concurrentStep` | M | - | ①並行実行（Quint/MBT で検証） |

## Quint 外の Lean 証明モジュール

| Lean ファイル | 定理名 | 対象 Rust パス | 根拠 |
|---|---|---|---|
| `tools/lean/Extra/Proofs.lean` | `helper_ok` | `crates/demo/src/lib.rs` | 純粋補助定理 |
"""


class QuintLeanInventoryTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self._write(
            "crates/demo/specs/sample.qnt",
            """module sample {
  // val commentedOut = true
  /* action blockCommented = true */
  val invOk = true
  action stepOne = true
  action concurrentStep = true
}
""",
        )
        self._write(
            "quint-verify/sample.json",
            '{"spec": "crates/demo/specs/sample.qnt", "main": "sample", "invariant": "invOk"}\n',
        )
        self._write("crates/demo/src/lib.rs", "pub fn ok() {}\n")
        self._write(
            "tools/lean/Demo/Proofs.lean",
            """/- sorry in a block comment is ignored -/
-- sorry in a line comment is ignored
theorem inv_ok : True := by
  trivial
""",
        )
        self._write(
            "tools/lean/Extra/Proofs.lean",
            """lemma helper_ok : True := by
  trivial
""",
        )
        self.doc = self._write("docs/design/quint-lean-coverage.md", VALID_DOC)

    def _write(self, rel: str, content: str) -> Path:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def test_real_repository_coverage_doc_passes(self) -> None:
        doc = REPO / "docs/design/quint-lean-coverage.md"
        errors, counts = qli.check_coverage(REPO, doc)
        self.assertEqual(errors, [])
        self.assertGreater(counts["L"], 0)
        self.assertGreater(counts["extra_lean_rows"], 0)

    def test_valid_fixture_passes_and_ignores_commented_sorry(self) -> None:
        errors, counts = qli.check_coverage(self.root, self.doc)
        self.assertEqual(errors, [])
        self.assertEqual(counts["L"], 1)
        self.assertEqual(counts["P"], 1)
        self.assertEqual(counts["M"], 1)
        self.assertEqual(counts["extra_lean_rows"], 1)

    def test_parallel_unregistered_additions_do_not_break_default_check(self) -> None:
        self._write("crates/demo/specs/parallel_new.qnt", "module parallel_new {\n  val invNew = true\n}\n")
        self._write(
            "quint-verify/parallel_new.json",
            '{"spec": "crates/demo/specs/parallel_new.qnt", "main": "parallel_new", "invariant": "invNew"}\n',
        )
        self._write("tools/lean/ParallelNew/Proofs.lean", "theorem new_thm : True := by trivial\n")
        errors, counts = qli.check_coverage(self.root, self.doc)
        self.assertEqual(errors, [])
        self.assertEqual(counts["unregistered_qv_specs"], 1)

        strict_errors, _ = qli.check_coverage(self.root, self.doc, strict_unregistered=True)
        self.assertTrue(any("parallel_new.qnt" in err for err in strict_errors), strict_errors)

    def test_negative_missing_qnt_file(self) -> None:
        (self.root / "crates/demo/specs/sample.qnt").unlink()
        errors, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any(".qnt file not found" in err for err in errors), errors)

    def test_negative_missing_qnt_symbol_and_commented_symbol(self) -> None:
        broken = VALID_DOC.replace("`invOk`", "`commentedOut`")
        self.doc.write_text(broken, encoding="utf-8")
        errors, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("symbol 'val commentedOut' not found" in err for err in errors), errors)

    def test_negative_missing_lean_theorem(self) -> None:
        broken = VALID_DOC.replace("inv_ok", "missing_thm")
        self.doc.write_text(broken, encoding="utf-8")
        errors, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("Lean theorem not found" in err for err in errors), errors)

    def test_negative_sorry_in_lean_theorem(self) -> None:
        self._write("tools/lean/Demo/Proofs.lean", "theorem inv_ok : True := by\n  sorry\n")
        errors, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("contains sorry" in err for err in errors), errors)

        self._write("tools/lean/Demo/Proofs.lean", "theorem inv_ok : True := by/- 説明 -/sorry\n")
        errors_inline, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("contains sorry" in err for err in errors_inline), errors_inline)

    def test_negative_missing_rust_path_for_planned_row(self) -> None:
        broken = VALID_DOC.replace("`crates/demo/src/lib.rs` | #1702", "`crates/demo/src/missing.rs` | #1702")
        self.doc.write_text(broken, encoding="utf-8")
        errors, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("Rust/tool path not found: crates/demo/src/missing.rs" in err for err in errors), errors)

    def test_negative_missing_issue_ref_for_p_and_question_rows(self) -> None:
        broken = VALID_DOC.replace("| #1702 |", "| 追跡なし |")
        self.doc.write_text(broken, encoding="utf-8")
        errors, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("status P requires issue reference" in err for err in errors), errors)

        question_row = "| `crates/demo/specs/sample.qnt` | `action` | `stepOne` | ? | - | 未記入 |\n"
        broken_q = VALID_DOC.replace(
            "| `crates/demo/specs/sample.qnt` | `action` | `stepOne` | P | `crates/demo/src/lib.rs` | #1702 |\n",
            question_row,
        )
        self.doc.write_text(broken_q, encoding="utf-8")
        errors_q, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("status ? requires issue reference" in err for err in errors_q), errors_q)

    def test_negative_empty_reason_for_m_row(self) -> None:
        broken = VALID_DOC.replace("①並行実行（Quint/MBT で検証）", "-")
        self.doc.write_text(broken, encoding="utf-8")
        errors, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("status M requires non-empty rationale" in err for err in errors), errors)

    def test_negative_duplicate_qnt_and_extra_lean_entries(self) -> None:
        dup_qnt = VALID_DOC.replace(
            "| `crates/demo/specs/sample.qnt` | `action` | `concurrentStep` | M | - | ①並行実行（Quint/MBT で検証） |",
            "| `crates/demo/specs/sample.qnt` | `val` | `invOk` | M | - | 重複登録 |",
        )
        self.doc.write_text(dup_qnt, encoding="utf-8")
        errors, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("duplicate Quint entry" in err for err in errors), errors)

        dup_extra = VALID_DOC + "| `tools/lean/Extra/Proofs.lean` | `helper_ok` | `crates/demo/src/lib.rs` | 重複 |\n"
        self.doc.write_text(dup_extra, encoding="utf-8")
        errors_e, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("duplicate Lean entry" in err for err in errors_e), errors_e)

        dup_l = VALID_DOC.replace(
            "| `crates/demo/specs/sample.qnt` | `action` | `stepOne` | P | `crates/demo/src/lib.rs` | #1702 |",
            "| `crates/demo/specs/sample.qnt` | `action` | `stepOne` | L | `tools/lean/Demo/Proofs.lean::inv_ok` | 重複 |",
        )
        self.doc.write_text(dup_l, encoding="utf-8")
        errors_l, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(
            any("duplicate Lean entry: tools/lean/Demo/Proofs.lean::inv_ok" in err for err in errors_l), errors_l
        )

        dup_cross = VALID_DOC + "| `tools/lean/Demo/Proofs.lean` | `inv_ok` | `crates/demo/src/lib.rs` | 交差重複 |\n"
        self.doc.write_text(dup_cross, encoding="utf-8")
        errors_c, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(
            any("duplicate Lean entry: tools/lean/Demo/Proofs.lean::inv_ok" in err for err in errors_c), errors_c
        )

    def test_negative_max_p_baseline_overflow(self) -> None:
        errors_ok, _ = qli.check_coverage(self.root, self.doc, max_p=1)
        self.assertEqual(errors_ok, [])
        errors_over, _ = qli.check_coverage(self.root, self.doc, max_p=0)
        self.assertTrue(any("exceeds --max-p baseline 0" in err for err in errors_over), errors_over)
        rc_over = qli.main(["--root", str(self.root), "--check", str(self.doc), "--max-p", "0"])
        self.assertEqual(rc_over, 1)

    def test_cli_exit_code_matches_validation(self) -> None:
        rc_ok = qli.main(["--root", str(self.root), "--check", str(self.doc)])
        self.assertEqual(rc_ok, 0)
        rc_report = qli.main(["--root", str(self.root), "--report"])
        self.assertEqual(rc_report, 0)
        self._write("tools/lean/Demo/Proofs.lean", "theorem inv_ok : True := by admit\n")
        rc_fail = qli.main(["--root", str(self.root), "--check", str(self.doc)])
        self.assertEqual(rc_fail, 1)

    def test_english_coverage_doc_passes(self) -> None:
        for heading in ("## Quint -> Lean Mapping Table", "## Quint → Lean Mapping Table"):
            with self.subTest(heading=heading):
                doc_en = (
                    VALID_DOC.replace("## Quint → Lean 対応表", heading)
                    .replace("## Quint 外の Lean 証明モジュール", "## Lean Proof Modules Outside Quint")
                    .replace(
                        "| .qnt | 種別 | 項目名 | 状態 | Lean 定理 / Rust 対象 | 追跡 / 根拠 |",
                        "| .qnt | Kind | Symbol | Status | Lean Theorem / Rust Target | Tracking / Rationale |",
                    )
                    .replace(
                        "| Lean ファイル | 定理名 | 対象 Rust パス | 根拠 |",
                        "| Lean File | Theorem | Rust Target | Rationale |",
                    )
                    .replace("①並行実行（Quint/MBT で検証）", "Concurrency verified via Quint/MBT")
                )
                self.doc.write_text(doc_en, encoding="utf-8")
                errors, counts = qli.check_coverage(self.root, self.doc)
                self.assertEqual(errors, [])
                self.assertEqual(counts["L"], 1)
                self.assertEqual(counts["P"], 1)
                self.assertEqual(counts["M"], 1)
                self.assertEqual(counts["extra_lean_rows"], 1)

    def test_negative_missing_or_malformed_english_section_headings(self) -> None:
        bad_qnt = VALID_DOC.replace("## Quint → Lean 対応表", "## Quint Lean Mapping")
        self.doc.write_text(bad_qnt, encoding="utf-8")
        errors, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("missing required section" in err for err in errors), errors)

        bad_extra = VALID_DOC.replace("## Quint 外の Lean 証明モジュール", "## Extra Lean Modules")
        self.doc.write_text(bad_extra, encoding="utf-8")
        errors_extra, _ = qli.check_coverage(self.root, self.doc)
        self.assertTrue(any("missing required section" in err for err in errors_extra), errors_extra)


if __name__ == "__main__":
    unittest.main()
