#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for scripts/check_examples_output.py (#1519)."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from check_examples_output import check_structure, verify_all, verify_stdout  # noqa: E402


def write_example(base: Path, name: str, *, include_cmd: bool = True, expected: str | None = "hello\n") -> None:
    for tree in ("examples", "expected"):
        (base / tree / name).parent.mkdir(parents=True, exist_ok=True)
    header = (
        f"// SPDX-License-Identifier: Apache-2.0\n\n//! Demo\n//! `cargo run -p fraktor-examples --example {Path(name).name}`\n"
        if include_cmd
        else "// SPDX-License-Identifier: Apache-2.0\n\n//! Demo without command\n"
    )
    (base / "examples" / f"{name}.rs").write_text(f"{header}\nfn main() {{}}\n", encoding="utf-8")
    if expected is not None:
        (base / "expected" / f"{name}.out").write_text(expected, encoding="utf-8")


class CheckExamplesOutputTest(unittest.TestCase):
    def test_matching_output_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            examples_dir = root / "examples"
            write_example(examples_dir, "smoke_hello", expected="hello, fraktor\n")
            errors = verify_all(root, examples_dir, runner=lambda _r, _n, _f: (0, "hello, fraktor\n", ""))
            self.assertEqual(errors, [])

    def test_broken_expected_output_fails_with_diff(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            examples_dir = root / "examples"
            write_example(examples_dir, "smoke_hello", expected="hello, broken\n")
            errors = verify_all(root, examples_dir, runner=lambda _r, _n, _f: (0, "hello, fraktor\n", ""))
            self.assertEqual(len(errors), 1)
            self.assertIn("-hello, broken", errors[0])
            self.assertIn("+hello, fraktor", errors[0])

    def test_missing_expected_file_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            examples_dir = Path(tmp) / "examples"
            write_example(examples_dir, "smoke_hello", expected=None)
            errors = check_structure(examples_dir)
            self.assertEqual(len(errors), 1)
            self.assertIn("missing expected output file", errors[0])

    def test_orphan_expected_file_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            examples_dir = Path(tmp) / "examples"
            write_example(examples_dir, "smoke_hello", expected="ok\n")
            (examples_dir / "expected" / "orphan.out").write_text("stale\n", encoding="utf-8")
            errors = check_structure(examples_dir)
            self.assertEqual(len(errors), 1)
            self.assertIn("orphan.out", errors[0])

    def test_missing_header_run_command_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            examples_dir = Path(tmp) / "examples"
            write_example(examples_dir, "smoke_hello", include_cmd=False, expected="ok\n")
            errors = check_structure(examples_dir)
            self.assertEqual(len(errors), 1)
            self.assertIn("cargo run -p fraktor-examples --example smoke_hello", errors[0])

    def test_nonzero_exit_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            examples_dir = root / "examples"
            write_example(examples_dir, "smoke_hello", expected="ok\n")
            errors = verify_all(root, examples_dir, runner=lambda _r, _n, _f: (101, "", "panic: boom"))
            self.assertEqual(len(errors), 1)
            self.assertIn("exited with 101", errors[0])

    def test_example_in_a_folder_runs_by_its_file_name(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            examples_dir = root / "examples"
            write_example(examples_dir, "actor/classic/classic_timers", expected="tick\n")
            ran: list[str] = []

            def runner(_root: Path, name: str, _all_features: bool) -> tuple[int, str, str]:
                ran.append(name)
                return 0, "tick\n", ""

            self.assertEqual(verify_all(root, examples_dir, runner=runner), [])
            self.assertEqual(ran, ["classic_timers"])

    def test_expected_file_in_another_folder_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            examples_dir = Path(tmp) / "examples"
            write_example(examples_dir, "actor/classic/classic_timers", expected=None)
            (examples_dir / "expected" / "actor" / "typed").mkdir(parents=True)
            (examples_dir / "expected" / "actor" / "typed" / "classic_timers.out").write_text("tick\n", encoding="utf-8")
            errors = check_structure(examples_dir)
            self.assertEqual(len(errors), 2)
            self.assertIn("missing expected output file", errors[0])
            self.assertIn("actor/typed/classic_timers.out", errors[1])

    def test_crlf_is_normalized(self) -> None:
        self.assertIsNone(verify_stdout("smoke_hello", "hello, fraktor\r\n", "hello, fraktor\n"))

    def test_repo_examples_structure_is_valid(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        self.assertEqual(check_structure(repo_root / "examples"), [])


if __name__ == "__main__":
    unittest.main()
