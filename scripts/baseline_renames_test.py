#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for crate-move rename detection in scripts/baseline_renames.py (#2184)."""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import baseline_renames  # noqa: E402
import check_domain_lean_coverage  # noqa: E402

BASELINE = "scripts/domain-lean-coverage-baseline.json"
TARGETS_DIR = "tools/lean/targets"


class BaselineRenamesCrateMoveTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        base_env = mock.patch.dict(os.environ)
        base_env.start()
        self.addCleanup(base_env.stop)
        for name in ("GITHUB_EVENT_NAME", "MBT_BASE_SHA"):
            os.environ.pop(name, None)

    def write(self, rel: str, text: str) -> None:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def run_domain_coverage(self, extra_args: list[str] | None = None) -> tuple[int, str]:
        stderr = io.StringIO()
        argv = ["--root", str(self.root), *(extra_args or [])]
        with contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(io.StringIO()):
            code = check_domain_lean_coverage.main(argv)
        return code, stderr.getvalue()

    def test_crate_move_with_modified_uncovered_file_passes_and_new_unproven_file_fails(self) -> None:
        old_crate = "crates/demo-kernel-domain"
        new_crate = "crates/moved-kernel-domain"
        old_file = f"{old_crate}/src/legacy.rs"
        new_file = f"{new_crate}/src/legacy.rs"
        self.write("tools/lean/Demo/Proofs.lean", "theorem ok : True := trivial\n")
        self.write(f"{TARGETS_DIR}/Demo.json", json.dumps({"rust_paths": [], "lean_paths": ["tools/lean/Demo/*"]}))
        self.write("Cargo.toml", f'[workspace]\nmembers = [\n  "{old_crate}",\n]\nresolver = "2"\n')
        self.write(
            f"{old_crate}/Cargo.toml", '[package]\nname = "demo-kernel-domain"\nversion = "0.1.0"\nedition = "2021"\n'
        )
        self.write(f"{old_crate}/src/lib.rs", "pub mod legacy;\n")
        self.write(old_file, "pub struct Legacy;\n")
        self.write(BASELINE, json.dumps({"uncovered_files": [old_file]}))
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.name", "Test"], cwd=self.root, check=True)
        subprocess.run(["git", "add", "."], cwd=self.root, check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=self.root, check=True)

        shutil.rmtree(self.root / old_crate)
        self.write("Cargo.toml", f'[workspace]\nmembers = [\n  "{new_crate}",\n]\nresolver = "2"\n')
        self.write(
            f"{new_crate}/Cargo.toml", '[package]\nname = "demo-kernel-domain"\nversion = "0.1.0"\nedition = "2021"\n'
        )
        self.write(f"{new_crate}/src/lib.rs", "pub mod legacy;\n")
        self.write(new_file, "// doc link updated\npub struct Legacy;\n")
        self.write(BASELINE, json.dumps({"uncovered_files": [new_file]}))
        self.assertEqual(self.run_domain_coverage(["--base", "HEAD"]), (0, ""))

        extra = f"{new_crate}/src/brand_new.rs"
        self.write(extra, "pub struct BrandNew;\n")
        self.write(BASELINE, json.dumps({"uncovered_files": [extra, new_file]}))
        code, err = self.run_domain_coverage(["--base", "HEAD"])
        self.assertEqual(code, 1)
        self.assertIn(f"{BASELINE}: added baseline entry {extra}", err)
        self.assertIn(f"{extra}: no target", err)

    def test_rejects_nested_dirs_separated_by_hyphen_sibling(self) -> None:
        base = {"pkg-a": "crates/x", "pkg-ab": "crates/y", "pkg-sub": "crates/z"}
        head = {"pkg-a": "crates/a", "pkg-ab": "crates/a-b", "pkg-sub": "crates/a/b"}
        with self.assertRaisesRegex(ValueError, "ambiguous nested destination"):
            baseline_renames.compute_crate_moves(base, head)


if __name__ == "__main__":
    unittest.main()
