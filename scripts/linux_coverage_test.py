#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise the job summary with Cargo and LLVM output fixtures."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("linux_coverage.py").resolve()
A = "SF:crates/a/src/lib.rs\nDA:2,3\nDA:4,0\nLF:2\nLH:1\nend_of_record\n"
B = "SF:crates/b/src/lib.rs\nDA:1,0\nLF:1\nLH:0\nend_of_record\n"


class CoverageTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        packages = []
        self.log = ""
        for name in ("a", "b", "fraktor-remote-port"):
            directory = self.root / "crates" / name
            packages.append({"name": name, "manifest_path": str(directory / "Cargo.toml")})
            passed = 2 if name == "a" else 0
            self.log += f"coverage-package={directory}\ntest result: ok. {passed} passed; 0 failed; 0 ignored\n"
        (self.root / "metadata.json").write_text(json.dumps({"packages": packages}))

    def report(self, lcov=A + B, log=None, success=False, failed=False):
        (self.root / "tests.log").write_text(self.log if log is None else log)
        (self.root / "coverage.info").write_text(lcov)
        args = ["--failed"] if failed else []
        result = subprocess.run([sys.executable, str(SCRIPT), *args], cwd=self.root, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0 if success else 1, result.stdout + result.stderr)
        if not success:
            self.assertNotIn("| Total |", result.stdout)
        return result.stdout

    def test_weighted_total_and_uncovered_files(self):
        summary = self.report(A.replace("SF:", f"SF:{self.root}/") + B, success=True)
        self.assertIn("| a | 1 | 2 | 50.00% | 2 |", summary)
        self.assertIn("| b | 0 | 1 | 0.00% | 0 |", summary)
        self.assertIn("| Total | 1 | 3 | 33.33% |", summary)
        self.assertIn("fraktor-remote-port", summary)
        self.assertIn("1 | `crates/b/src/lib.rs`", summary)

    def test_missing_instrumentation(self):
        self.assertIn("b missing executable lines", self.report(A))
        self.assertIn("missing", self.report(""))

    def test_invalid_line_counts(self):
        for bad in ("LF:3", "LH:2", "DA:2,4", "DA:4,-2"):
            with self.subTest(bad=bad):
                key = bad[:2]
                original = {"LF": "LF:2", "LH": "LH:1", "DA": "DA:4,0"}[key]
                self.assertIn("lib.rs", self.report(A.replace(original, bad) + B))

    def test_partial_duplicate_and_out_of_scope_records(self):
        for data in (
            A + B[:-4],
            A + B + A,
            A + B + A.replace("lib.rs", "lib_test.rs"),
            A + B + A.replace("src/", "tests/"),
            A + B + A.replace("src/", "src/generated/"),
        ):
            with self.subTest(data=data):
                self.assertIn("Invalid", self.report(data))

    def test_failed_command_overrides_complete_output(self):
        self.assertIn("command failed", self.report(failed=True))

    def test_multiple_test_binaries(self):
        log = self.log + f"coverage-package={self.root}/crates/a\ntest result: ok. 3 passed; 0 failed; 0 ignored\n"
        self.assertIn("| Total | 1 | 3 | 33.33% | 5 |", self.report(log=log, success=True))

    def test_missing_and_failed_runs(self):
        self.assertIn("not run", self.report(log=self.log.replace("crates/b", "crates/a")))
        self.assertIn("failed", self.report(log=self.log.replace("ok.", "FAILED.")))
        self.assertIn("no tests passed", self.report(log=self.log.replace("2 passed", "0 passed")))
        self.assertIn("incomplete", self.report(log=self.log + f"coverage-package={self.root}/crates/b\n"))


if __name__ == "__main__":
    unittest.main()
