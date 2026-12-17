# SPDX-License-Identifier: Apache-2.0
"""Exercise the job summary with Cargo and LLVM output fixtures."""

import json
import subprocess
import sys
import tempfile
import textwrap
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
        self.packages = {}
        self.artifacts = []
        self.log = ""
        for name in ("a", "b", "fraktor-remote-port"):
            manifest = self.root / "crates" / name / "Cargo.toml"
            self.packages[name] = {"id": name, "name": name, "manifest_path": str(manifest), "targets": []}
            self.log += self.binary(name, name, "lib", 2 if name == "a" else 0)

    def binary(self, package, name, kind, passed):
        target = {"kind": [kind], "name": name, "test": True}
        self.packages[package]["targets"].append(target)
        path = f"/target/{name}-{package}"
        self.artifacts.append(
            {
                "reason": "compiler-artifact",
                "package_id": package,
                "target": target,
                "features": [],
                "profile": {"test": True},
                "executable": path,
            }
        )
        return f"coverage-binary={path}\ntest result: ok. {passed} passed; 0 failed; 0 ignored\n"

    def report(self, lcov=A + B, log=None, success=False, failed=False):
        (self.root / "metadata.json").write_text(json.dumps({"packages": list(self.packages.values())}))
        events = self.artifacts + [{"reason": "build-finished", "success": True}]
        (self.root / "binaries.jsonl").write_text("".join(json.dumps(event) + "\n" for event in events))
        (self.root / "tests.log").write_text(self.log if log is None else log)
        (self.root / "coverage.info").write_text(lcov)
        args = ["--failed"] if failed else []
        result = subprocess.run(
            [sys.executable, str(SCRIPT), *args], cwd=self.root, capture_output=True, text=True, check=False
        )
        self.assertEqual(result.returncode, 0 if success else 1, result.stdout + result.stderr)
        if not success:
            self.assertNotIn("| Total |", result.stdout)
        return result.stdout

    def test_runner_keeps_registration_out_of_stdout(self):
        workflow = SCRIPT.parents[1] / ".github/workflows/linux-coverage.yml"
        body = workflow.read_text().split("package-runner\" <<'EOF'", 1)[1].split("EOF", 1)[0]
        runner = ["bash", "-c", textwrap.dedent(body), "package-runner"]
        output = "example output\n"
        result = subprocess.run(
            [*runner, "cat"],
            input=output,
            env={"RUNNER_TEMP": str(self.root), "PATH": "/usr/bin:/bin"},
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual(result.stdout, output)
        self.assertEqual(result.stderr, "coverage-binary=cat\n")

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

    def test_missing_second_binary_in_same_crate(self):
        self.binary("a", "second", "test", 1)
        self.assertIn("a/test/second not run", self.report())

    def test_zero_test_binary_completed_and_exclusions(self):
        self.log += self.binary("a", "empty", "test", 0)
        self.packages["a"]["targets"].extend(
            [
                {"kind": ["test"], "name": "optional", "test": True, "required-features": ["tracing"]},
                {"kind": ["bin"], "name": "disabled", "test": False},
            ]
        )
        summary = self.report(success=True)
        self.assertIn("a/test/empty completed with 0 tests passed", summary)
        self.assertIn("a/test/optional excluded (requires tracing)", summary)
        self.assertIn("a/bin/disabled excluded (test=false)", summary)
        self.assertIn("| Total | 1 | 3 | 33.33% | 2 |", summary)

    def test_duplicate_binary_does_not_replace_missing_one(self):
        self.binary("a", "second", "test", 1)
        summary = self.report(log=self.log + self.log)
        self.assertIn("duplicate", summary)
        self.assertIn("a/test/second not run", summary)

    def test_missing_build_artifact(self):
        self.artifacts.pop(0)
        self.assertIn("a/lib/a missing", self.report())

    def test_enabled_feature_cannot_excuse_missing_binary(self):
        self.artifacts[0]["features"] = ["tracing"]
        self.packages["a"]["targets"].append(
            {"kind": ["test"], "name": "logger", "test": True, "required-features": ["tracing"]}
        )
        self.assertIn("a/test/logger missing from Cargo test build", self.report())

    def test_multiple_test_binaries(self):
        self.log += self.binary("a", "integration", "test", 3)
        self.log += self.binary("b", "integration", "test", 1)
        self.assertIn("| Total | 1 | 3 | 33.33% | 6 |", self.report(success=True))

    def test_missing_and_failed_runs(self):
        self.assertIn("unexpected", self.report(log=self.log.replace("/target/b-b", "/target/unknown")))
        self.assertIn("failed", self.report(log=self.log.replace("ok.", "FAILED.")))
        self.assertIn("no tests passed", self.report(log=self.log.replace("2 passed", "0 passed")))
        second = self.binary("a", "second", "test", 1)
        self.assertIn("incomplete", self.report(log=self.log + second.split("test result:")[0]))


if __name__ == "__main__":
    unittest.main()
