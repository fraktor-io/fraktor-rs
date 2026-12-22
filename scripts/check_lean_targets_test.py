#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/check_lean_targets.py (#2142, #2426)."""

from __future__ import annotations

import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_lean_targets  # noqa: E402
import lean_axioms_parse  # noqa: E402
import lean_verify_ci  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def copy_minimal_repo(dst: Path) -> None:
    shutil.copytree(ROOT / "tools/lean/targets", dst / "tools/lean/targets")
    for rel in ("tools/lean/lakefile.lean", ".github/workflows/lean-verify.yml"):
        src = ROOT / rel
        target = dst / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, target)


class CheckLeanTargetsTests(unittest.TestCase):
    def test_real_repository_passes(self) -> None:
        self.assertEqual(check_lean_targets.check_all(ROOT), [])

    def test_lean_lib_declared_in_the_lakefile_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            lakefile = root / "tools/lean/lakefile.lean"
            lakefile.write_text(
                lakefile.read_text(encoding="utf-8") + "\n@[default_target] lean_lib «StaticLib» {}\n", encoding="utf-8"
            )
            errors = check_lean_targets.check_lakefile_sync(root)
            self.assertTrue(any("StaticLib" in e and "tools/lean/targets/StaticLib.json" in e for e in errors), errors)

    def test_retired_targets_json_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            (root / "tools/lean/targets.json").write_text("{}", encoding="utf-8")
            errors = check_lean_targets.check_lakefile_sync(root)
            self.assertTrue(any("targets.json is retired" in e for e in errors), errors)

    def test_target_without_its_root_module_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            errors = check_lean_targets.check_target_paths(root, lean_verify_ci.load_targets(root))
            self.assertTrue(any("tools/lean/tooling/syn-check/SynCheck.lean" in e for e in errors), errors)
            self.assertTrue(any("tools/lean/product/RoundUp.lean" in e for e in errors), errors)

    def test_pull_request_paths_filter_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            wf = root / ".github/workflows/lean-verify.yml"
            wf.write_text(
                wf.read_text(encoding="utf-8").replace(
                    "  pull_request:\n", "  pull_request:\n    paths:\n      - tools/lean/**\n", 1
                ),
                encoding="utf-8",
            )
            errors = check_lean_targets.check_workflow_ssot(root)
            self.assertTrue(any("paths/paths-ignore" in e for e in errors), errors)

    def test_hardcoded_start_env_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            wf = root / ".github/workflows/lean-verify.yml"
            wf.write_text(
                wf.read_text(encoding="utf-8").replace(
                    "  LEAN_DIR: tools/lean\n", "  LEAN_DIR: tools/lean\n  BITS_START: crate::bits\n", 1
                ),
                encoding="utf-8",
            )
            errors = check_lean_targets.check_workflow_ssot(root)
            self.assertTrue(any("BITS_START" in e for e in errors), errors)

    def test_missing_depends_on_for_cross_target_import_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            proof = root / "tools/lean/product/PermitAcquire/Proofs.lean"
            proof.parent.mkdir(parents=True, exist_ok=True)
            proof.write_text("import RestartHistory.Funs\n", encoding="utf-8")
            targets = lean_verify_ci.load_targets(root)
            for target in targets:
                if target["name"] == "PermitAcquire":
                    target["depends_on"] = []
            errors = check_lean_targets.check_lean_import_dependencies(root, targets)
            self.assertTrue(any("PermitAcquire" in e and "RestartHistory" in e for e in errors), errors)

    def test_nested_lean_file_cross_target_import_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            nested = root / "tools/lean/tooling/syn-check/SynCheck/Spec.lean"
            nested.parent.mkdir(parents=True, exist_ok=True)
            nested.write_text("import RestartHistory.Funs\n", encoding="utf-8")
            errors = check_lean_targets.check_lean_import_dependencies(root, lean_verify_ci.load_targets(root))
            self.assertTrue(any("SynCheck" in e and "RestartHistory" in e for e in errors), errors)

    def test_src_dir_dot_checks_imports_like_no_src_dir(self) -> None:
        for src_dir in (".", "./"):
            with self.subTest(src_dir=src_dir), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                copy_minimal_repo(root)
                proof = root / "tools/lean" / "PoolDrain" / "Proofs.lean"
                proof.parent.mkdir(parents=True, exist_ok=True)
                proof.write_text("import RestartHistory.Funs\n", encoding="utf-8")
                targets = lean_verify_ci.load_targets(root)
                for target in targets:
                    if target["name"] == "PoolDrain":
                        target["depends_on"] = []
                        target["src_dir"] = src_dir
                        target["lean_paths"] = [f"tools/lean/{target['name']}/*"]
                errors = check_lean_targets.check_lean_import_dependencies(root, targets)
                self.assertTrue(any("PoolDrain" in e and "'RestartHistory'" in e for e in errors), errors)

    def test_import_of_a_root_named_unlike_its_target_names_the_target(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            proof = root / "tools/lean/product/PoolDrain/Proofs.lean"
            proof.parent.mkdir(parents=True, exist_ok=True)
            proof.write_text("import Alternate.Funs\nimport Mathlib.Tactic\n", encoding="utf-8")
            targets = lean_verify_ci.load_targets(root)
            for target in targets:
                if target["name"] == "TokenBucket":
                    target["roots"] = ["Alternate"]
            errors = check_lean_targets.check_lean_import_dependencies(root, targets)
            self.assertEqual(
                [e for e in errors if "PoolDrain" in e],
                ["tools/lean/targets/PoolDrain.json: imports 'TokenBucket' without declaring depends_on"],
            )

    def test_files_under_a_root_named_unlike_its_target_are_scanned(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            proof = root / "tools/lean/other/Alternate/Proofs.lean"
            proof.parent.mkdir(parents=True, exist_ok=True)
            proof.write_text("import RestartHistory.Funs\n", encoding="utf-8")
            targets = lean_verify_ci.load_targets(root)
            for target in targets:
                if target["name"] == "PoolDrain":
                    target["roots"] = ["Alternate"]
                    target["src_dir"] = "other"
                    target["lean_paths"] = ["tools/lean/other/Alternate.lean", "tools/lean/other/Alternate/*"]
                    target["depends_on"] = []
            errors = check_lean_targets.check_lean_import_dependencies(root, targets)
            self.assertIn(
                "tools/lean/targets/PoolDrain.json: imports 'RestartHistory' without declaring depends_on", errors
            )

    def test_a_target_does_not_own_the_shared_files_beside_it(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for rel, text in (
                ("tools/lean/other/Base/Types.lean", "import Deep.Types\n"),
                ("tools/lean/other/User/Proofs.lean", "import Base.Types\n"),
            ):
                path = root / rel
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text, encoding="utf-8")
            targets = [
                {"name": "Deep", "src_dir": "other", "lean_paths": []},
                {"name": "Base", "src_dir": "other", "lean_paths": ["tools/lean/other/Base/*"], "depends_on": ["Deep"]},
                {
                    "name": "User",
                    "src_dir": "other",
                    "lean_paths": ["tools/lean/other/User/*", "tools/lean/other/Base/Types.lean"],
                    "depends_on": ["Base"],
                },
            ]
            self.assertEqual(check_lean_targets.check_lean_import_dependencies(root, targets), [])

    def test_a_target_does_not_own_the_files_of_a_longer_name(self) -> None:
        files = [
            "tools/lean/other/CircuitBreaker.lean",
            "tools/lean/other/CircuitBreaker/Proofs.lean",
            "tools/lean/other/CircuitBreakerRegistry/Types.lean",
        ]
        target = {
            "name": "CircuitBreaker",
            "src_dir": "other",
            "lean_paths": [files[0], "tools/lean/other/CircuitBreaker/*", files[2]],
        }
        owned = lean_axioms_parse.target_own_files(target, [(rel, Path(rel)) for rel in files])
        self.assertEqual([rel for rel, _ in owned], files[:2])

    def test_import_owner_takes_the_longest_root(self) -> None:
        owners = {"Foo": "Foo", "Foo.Bar": "Other"}
        self.assertEqual(check_lean_targets.import_owner("Foo.Bar.Baz", owners), "Other")
        self.assertEqual(check_lean_targets.import_owner("Foo.Qux", owners), "Foo")
        self.assertIsNone(check_lean_targets.import_owner("Mathlib.Tactic", owners))

    def test_invalid_target_file_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            (root / "tools/lean/targets/RoundUp.json").write_text("{broken", encoding="utf-8")
            errors = check_lean_targets.check_all(root)
            self.assertTrue(errors)


if __name__ == "__main__":
    unittest.main()
