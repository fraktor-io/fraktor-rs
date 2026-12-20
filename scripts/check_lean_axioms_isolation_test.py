#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/check_lean_axioms_isolation.py (#1997)."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import check_lean_axioms_isolation as checker  # noqa: E402


def write(root: Path, rel: str, text: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def make_clean_target(root: Path, name: str = "Demo") -> None:
    write(
        root,
        f"tools/lean/targets/{name}.json",
        json.dumps(
            {
                "rust_paths": [],
                "lean_paths": [f"tools/lean/{name}.lean", f"tools/lean/{name}/*"],
                "axioms_file": f"{name}/Axioms.lean",
                "extract": None,
            }
        ),
    )
    write(root, f"tools/lean/{name}.lean", f"import {name}.Spec\nimport {name}.Proofs\n")
    write(root, f"tools/lean/{name}/Spec.lean", f"namespace {name}.Spec\ndef ok : Bool := true\nend {name}.Spec\n")
    write(
        root,
        f"tools/lean/{name}/Proofs.lean",
        f"import {name}.Spec\nnamespace {name}.Proofs\n"
        f"private theorem helper : True := trivial\n"
        f"theorem main_ok : {name}.Spec.ok = true := rfl\n"
        f"end {name}.Proofs\n",
    )
    write(root, f"tools/lean/{name}/Axioms.lean", f"import {name}\n#print axioms {name}.Proofs.main_ok\n")


class LeanAxiomsIsolationTests(unittest.TestCase):
    def test_real_repository_passes(self) -> None:
        violations = checker.check_all(ROOT)
        self.assertEqual(violations, [], "\n".join(v.format() for v in violations[:20]))

    def test_clean_synthetic_target_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            self.assertEqual(checker.check_all(root), [])

    def test_negative_control_spec_importing_proofs_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            write(
                root,
                "tools/lean/Demo/Spec.lean",
                "import Demo.Proofs\nnamespace Demo.Spec\ndef ok : Bool := true\nend Demo.Spec\n",
            )
            violations = checker.check_all(root)
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].rule, "spec-proof-isolation")
            self.assertEqual(violations[0].path, "tools/lean/Demo/Spec.lean")
            self.assertIn("Demo.Proofs", violations[0].message)

    def test_negative_control_spec_transitively_importing_proofs_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            write(root, "tools/lean/Demo/Bridge.lean", "import Demo.Proofs\n")
            write(
                root,
                "tools/lean/Demo/Spec.lean",
                "import Demo.Bridge\nnamespace Demo.Spec\ndef ok : Bool := true\nend Demo.Spec\n",
            )
            violations = checker.check_all(root)
            iso = [v for v in violations if v.rule == "spec-proof-isolation"]
            self.assertEqual(len(iso), 1)
            self.assertEqual(iso[0].path, "tools/lean/Demo/Spec.lean")
            self.assertIn("Demo.Bridge -> Demo.Proofs", iso[0].message)

    def test_negative_control_spec_transitively_importing_proofs_via_unmapped_helper_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            write(root, "tools/lean/UnmappedHelper.lean", "import Demo.Proofs\n")
            write(
                root,
                "tools/lean/Demo/Spec.lean",
                "import UnmappedHelper\nnamespace Demo.Spec\ndef ok : Bool := true\nend Demo.Spec\n",
            )
            violations = checker.check_all(root)
            iso = [v for v in violations if v.rule == "spec-proof-isolation"]
            self.assertEqual(len(iso), 1)
            self.assertEqual(iso[0].path, "tools/lean/Demo/Spec.lean")
            self.assertIn("UnmappedHelper -> Demo.Proofs", iso[0].message)

    def test_negative_control_spec_transitively_importing_proofs_via_src_dir_helper_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write(
                root,
                "tools/lean/targets/Custom.json",
                json.dumps(
                    {
                        "rust_paths": [],
                        "lean_paths": ["tools/lean/custom/*"],
                        "axioms_file": "custom/Custom/Axioms.lean",
                        "extract": None,
                        "src_dir": "custom",
                    }
                ),
            )
            write(root, "tools/lean/custom/Custom.lean", "import Custom.Spec\nimport Custom.Proofs\n")
            write(root, "tools/lean/custom/LocalHelper.lean", "import Custom.Proofs\n")
            write(
                root,
                "tools/lean/custom/Custom/Spec.lean",
                "import LocalHelper\nnamespace Custom.Spec\ndef ok : Bool := true\nend Custom.Spec\n",
            )
            write(
                root,
                "tools/lean/custom/Custom/Proofs.lean",
                "import Custom.Spec\nnamespace Custom.Proofs\n"
                "theorem main_ok : Custom.Spec.ok = true := rfl\n"
                "end Custom.Proofs\n",
            )
            write(root, "tools/lean/custom/Custom/Axioms.lean", "import Custom\n#print axioms Custom.Proofs.main_ok\n")
            violations = checker.check_all(root)
            iso = [v for v in violations if v.rule == "spec-proof-isolation"]
            self.assertEqual(len(iso), 1)
            self.assertEqual(iso[0].path, "tools/lean/custom/Custom/Spec.lean")
            self.assertIn("LocalHelper -> Custom.Proofs", iso[0].message)

    def test_negative_control_spec_importing_axioms_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            write(
                root,
                "tools/lean/Demo/Spec.lean",
                "import Demo.Axioms\nnamespace Demo.Spec\ndef ok : Bool := true\nend Demo.Spec\n",
            )
            violations = checker.check_all(root)
            iso = [v for v in violations if v.rule == "spec-proof-isolation"]
            self.assertEqual(len(iso), 1)
            self.assertIn("Demo.Axioms", iso[0].message)

    def test_commented_spec_import_is_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            write(
                root,
                "tools/lean/Demo/Spec.lean",
                "-- import Demo.Proofs\n/- import Demo.Axioms -/\n"
                "namespace Demo.Spec\ndef ok : Bool := true\nend Demo.Spec\n",
            )
            self.assertEqual(checker.check_all(root), [])

    def test_negative_control_unaudited_theorem_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            write(
                root,
                "tools/lean/Demo/Proofs.lean",
                "import Demo.Spec\nnamespace Demo.Proofs\n"
                "theorem main_ok : Demo.Spec.ok = true := rfl\n"
                "theorem sneaky_unprinted : True := trivial\n"
                "end Demo.Proofs\n",
            )
            violations = checker.check_all(root)
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].rule, "missing-axiom-audit")
            self.assertEqual(violations[0].path, "tools/lean/Demo/Axioms.lean")
            self.assertIn("Demo.Proofs.sneaky_unprinted", violations[0].message)
            self.assertIn("tools/lean/Demo/Proofs.lean", violations[0].message)

    def test_negative_control_commented_out_print_axioms_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            write(root, "tools/lean/Demo/Axioms.lean", "import Demo\n-- #print axioms Demo.Proofs.main_ok\n")
            violations = checker.check_all(root)
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].rule, "missing-axiom-audit")
            self.assertIn("Demo.Proofs.main_ok", violations[0].message)

    def test_negative_control_null_axioms_file_with_theorems_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            write(
                root,
                "tools/lean/targets/Demo.json",
                json.dumps(
                    {
                        "rust_paths": [],
                        "lean_paths": ["tools/lean/Demo.lean", "tools/lean/Demo/*"],
                        "axioms_file": None,
                        "extract": None,
                    }
                ),
            )
            violations = checker.check_all(root)
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].rule, "missing-axioms-file")
            self.assertEqual(violations[0].path, "tools/lean/targets/Demo.json")
            self.assertIn("Demo.Proofs.main_ok", violations[0].message)

    def test_negative_control_axioms_missing_import_of_declaring_file_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            write(root, "tools/lean/Demo/Axioms.lean", "import Demo.Spec\n#print axioms Demo.Proofs.main_ok\n")
            violations = checker.check_all(root)
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].rule, "axioms-missing-import")
            self.assertIn("tools/lean/Demo/Proofs.lean", violations[0].message)

    def test_negative_control_coverage_l_status_theorem_missing_from_axioms_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_clean_target(root)
            write(
                root,
                "docs/design/quint-lean-coverage.md",
                "## Quint → Lean Mapping Table\n\n"
                "| Spec | Kind | Symbol | Status | Target | Note |\n"
                "|---|---|---|---|---|---|\n"
                "| `crates/x/a.qnt` | `val` | `inv` | L | `tools/lean/Demo/Proofs.lean::unlisted_l_thm` | ok |\n\n"
                "## Lean Proof Modules Outside Quint\n\n"
                "| Lean | Theorem | Rust | Note |\n"
                "|---|---|---|---|\n"
                "| `tools/lean/Demo/Proofs.lean` | `main_ok` | `crates/x` | ok |\n",
            )
            violations = checker.check_all(root)
            cov = [v for v in violations if v.rule == "coverage-missing-axiom-audit"]
            self.assertEqual(len(cov), 1)
            self.assertEqual(cov[0].path, "docs/design/quint-lean-coverage.md")
            self.assertIn("unlisted_l_thm", cov[0].message)

    def test_open_and_partial_namespace_end_resolution(self) -> None:
        decls = checker.parse_public_theorems(
            "tools/lean/X/Proofs.lean",
            "namespace A.B\n"
            "section Helper\n"
            "theorem t1 : True := trivial\n"
            "end Helper\n"
            "end B\n"
            "theorem t2 : True := trivial\n"
            "end A\n",
        )
        self.assertEqual([d.fqn for d in decls], ["A.B.t1", "A.t2"])
        printed = checker.parse_printed_axioms("open A.B\n#print axioms t1\n#print axioms A.t2\n")
        self.assertIn("A.B.t1", printed)
        self.assertIn("A.t2", printed)


if __name__ == "__main__":
    unittest.main()
