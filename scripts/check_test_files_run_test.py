#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Controls for check_test_files_run.py on temporary repositories.

The negative control is the runner of main before this check: ci.yml ran
`report_qnt_gaps_test.py EvidencePolicyTests` only, and `ReportTests` broke
with the kernel crate split (830726fde, #1122) without any gate failing
(#1383, #1500).
"""

from __future__ import annotations

import contextlib
import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_test_files_run  # noqa: E402

CI_BEFORE = """jobs:
  check:
    steps:
      - name: Report Quint and MBT gaps
        run: |
          python3 scripts/report_qnt_gaps.py --base "$MBT_BASE_SHA" --fetch-base | tee -a "$GITHUB_STEP_SUMMARY"
          python3 scripts/report_qnt_gaps_test.py EvidencePolicyTests
"""


class TestFilesRunTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        subprocess.run(["git", "-C", str(self.root), "init", "-q"], check=True)
        self.write("scripts/report_qnt_gaps_test.py", "")
        self.write(".github/workflows/ci.yml", CI_BEFORE)
        self.write("scripts/check_fast_gates.sh", "#!/usr/bin/env bash\n")

    def write(self, path, text):
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(text, encoding="utf-8")
        subprocess.run(["git", "-C", str(self.root), "add", path], check=True)

    def unrun(self):
        return check_test_files_run.unrun(self.root)

    def test_a_test_class_selector_is_a_partial_run(self):
        self.assertEqual(self.unrun(), {"scripts/report_qnt_gaps_test.py": "一部だけ流れている（EvidencePolicyTests）"})

    def test_a_full_run_in_the_fast_gates_passes(self):
        self.write("scripts/check_fast_gates.sh", "uv run --with pyyaml python3 scripts/report_qnt_gaps_test.py\n")
        self.assertEqual(self.unrun(), {})

    def test_a_test_the_fast_gates_select_passes(self):
        self.write("scripts/select_fast_gates.py", 'print("scripts/report_qnt_gaps_test.py")\n')
        self.assertEqual(self.unrun(), {})

    def test_a_test_the_fast_gates_do_not_select_is_still_checked(self):
        self.write("scripts/select_fast_gates.py", 'print("scripts/other_test.py")\n')
        self.assertEqual(self.unrun(), {"scripts/report_qnt_gaps_test.py": "一部だけ流れている（EvidencePolicyTests）"})

    def test_a_failing_selector_fails_the_check(self):
        self.write("scripts/select_fast_gates.py", 'import sys\nsys.exit("error: no tracked *_test.py")\n')
        errors = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(errors):
            code = check_test_files_run.main(["--root", str(self.root)])
        self.assertEqual(code, 1)
        self.assertIn("no tracked *_test.py", errors.getvalue())

    def test_a_full_run_in_a_workflow_passes(self):
        self.write(".github/workflows/ci.yml", CI_BEFORE.replace(" EvidencePolicyTests", ""))
        self.assertEqual(self.unrun(), {})

    def test_options_and_pipes_after_the_path_still_count_as_full(self):
        self.write(".github/workflows/ci.yml", CI_BEFORE.replace(" EvidencePolicyTests", " -v | tee log"))
        self.assertEqual(self.unrun(), {})

    def test_a_commented_out_run_does_not_count(self):
        self.write("scripts/check_fast_gates.sh", "# uv run python3 scripts/report_qnt_gaps_test.py\n")
        self.write(
            ".github/workflows/ci.yml",
            "jobs:\n  check:\n    steps:\n      # - run: python3 scripts/report_qnt_gaps_test.py\n",
        )
        self.assertEqual(self.unrun()["scripts/report_qnt_gaps_test.py"], "どの検査からも流れていない")

    def test_a_trailing_comment_does_not_look_like_a_selector(self):
        self.write("scripts/check_fast_gates.sh", "uv run python3 scripts/report_qnt_gaps_test.py  # all classes\n")
        self.assertEqual(self.unrun(), {})

    def test_a_redirection_is_not_an_argument(self):
        for tail in (
            " -v 2>&1 | tee log",
            " 2>/dev/null",
            " -q 1> out.txt",
            " > out.txt",
            " </dev/null",
            " >out.txt && echo done",
            " -v>/dev/null",
            " & wait",
            " &>log",
            "); echo done",
        ):
            with self.subTest(tail=tail):
                self.write(".github/workflows/ci.yml", CI_BEFORE.replace(" EvidencePolicyTests", tail))
                self.assertEqual(self.unrun(), {})
        for tail in (
            " </dev/null EvidencePolicyTests",
            " 2>&1 -k Evidence",
            " > out.txt EvidencePolicyTests",
            " -v>/dev/null EvidencePolicyTests",
            " >log#txt EvidencePolicyTests",
        ):
            with self.subTest(tail=tail):
                self.write(".github/workflows/ci.yml", CI_BEFORE.replace(" EvidencePolicyTests", tail))
                self.assertIn("一部だけ流れている", self.unrun()["scripts/report_qnt_gaps_test.py"])
        self.write(".github/workflows/ci.yml", CI_BEFORE.replace(" EvidencePolicyTests", " 2"))
        self.assertIn("一部だけ流れている", self.unrun()["scripts/report_qnt_gaps_test.py"])

    def test_every_run_on_one_line_counts(self):
        both = "python3 scripts/report_qnt_gaps_test.py EvidencePolicyTests; python3 scripts/report_qnt_gaps_test.py\n"
        self.write(".github/workflows/ci.yml", both)
        self.assertEqual(self.unrun(), {})
        self.write(".github/workflows/ci.yml", both.replace("test.py\n", "test.py ReportTests\n"))
        self.assertIn("一部だけ流れている", self.unrun()["scripts/report_qnt_gaps_test.py"])

    def test_a_selector_after_an_option_is_a_partial_run(self):
        for arguments in ("-v EvidencePolicyTests", "-k Evidence", "-v -k Evidence"):
            with self.subTest(arguments=arguments):
                self.write(".github/workflows/ci.yml", CI_BEFORE.replace("EvidencePolicyTests", arguments))
                self.assertIn("一部だけ流れている", self.unrun()["scripts/report_qnt_gaps_test.py"])

    def test_a_hash_inside_quotes_is_kept(self):
        self.assertEqual(
            check_test_files_run.without_comments("echo '#x' && python3 a_test.py # tail"),
            "echo '#x' && python3 a_test.py ",
        )

    def test_a_file_no_runner_names_is_reported(self):
        self.write("tools/opencode-router/opencode_router_test.py", "")
        self.assertEqual(self.unrun()["tools/opencode-router/opencode_router_test.py"], "どの検査からも流れていない")

    def test_a_longer_name_does_not_count_for_a_shorter_one(self):
        self.write("scripts/report_qnt_gaps_test.py", "")
        self.write("scripts/check_fast_gates.sh", "python3 scripts/report_qnt_gaps_test.py.bak\n")
        self.assertIn("scripts/report_qnt_gaps_test.py", self.unrun())

    def test_untracked_files_are_not_checked(self):
        (self.root / "scratch_test.py").write_text("", encoding="utf-8")
        self.assertNotIn("scratch_test.py", self.unrun())

    def without_entry_point(self):
        return check_test_files_run.without_entry_point(self.root)

    def test_a_file_without_a_main_block_runs_zero_tests(self):
        self.write("tools/license-headers/license_headers_cli_test.py", "import unittest\n\nclass T(unittest.TestCase):\n    def test_x(self):\n        pass\n")
        self.assertEqual(
            self.without_entry_point()["tools/license-headers/license_headers_cli_test.py"],
            "has no `if __name__ == \"__main__\":` block that calls a test runner, so running it executes zero tests",
        )

    def test_a_main_block_without_a_runner_call_runs_zero_tests(self):
        for source in (
            'if __name__ == "__main__":\n    pass\n',
            'if __name__ == "__main__":\n    pass\nelse:\n    unittest.main()\n',
            'if __name__ == "__main__":\n    def main():\n        unittest.main()\n',
            'if __name__ == "__main__":\n    run = lambda: unittest.main()\n',
        ):
            with self.subTest(source=source):
                self.write("scripts/report_qnt_gaps_test.py", source)
                self.assertIn("scripts/report_qnt_gaps_test.py", self.without_entry_point())

    def test_every_runner_shape_in_use_passes(self):
        for body in (
            "    unittest.main()\n",
            "    raise SystemExit(main())\n",
            "    with contextlib.suppress(BrokenPipeError):\n        raise SystemExit(main())\n",
            '    if Path(sys.argv[0]).name == "quint":\n        sys.exit(fake_quint())\n    unittest.main()\n',
        ):
            with self.subTest(body=body):
                self.write("scripts/report_qnt_gaps_test.py", f'if "__main__" == __name__:\n{body}')
                self.write("scripts/other_test.py", f'if __name__ == "__main__":\n{body}')
                self.assertEqual(self.without_entry_point(), {})

    def test_a_selected_test_that_is_not_named_test_is_checked(self):
        self.write("scripts/report_qnt_gaps_test.py", 'if __name__ == "__main__":\n    unittest.main()\n')
        self.write("scripts/check_crate_packaging.py", "def main():\n    return 0\n")
        self.write("scripts/select_fast_gates.py", 'print("scripts/check_crate_packaging.py")\n')
        self.assertEqual(list(self.without_entry_point()), ["scripts/check_crate_packaging.py"])

    def test_a_file_that_does_not_parse_is_reported(self):
        self.write("scripts/report_qnt_gaps_test.py", "def (\n")
        self.assertIn("does not parse", self.without_entry_point()["scripts/report_qnt_gaps_test.py"])

    def test_the_cli_fails_on_a_file_without_an_entry_point(self):
        self.write("scripts/check_fast_gates.sh", "uv run python3 scripts/report_qnt_gaps_test.py\n")
        errors = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(errors):
            code = check_test_files_run.main(["--root", str(self.root)])
        self.assertEqual(code, 1)
        self.assertIn("scripts/report_qnt_gaps_test.py: has no `if __name__", errors.getvalue())
        self.assertIn("unittest.main()", errors.getvalue())

    def test_the_cli_names_the_fix_and_fails(self):
        errors = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(errors):
            code = check_test_files_run.main(["--root", str(self.root)])
        self.assertEqual(code, 1)
        self.assertIn(
            "scripts/report_qnt_gaps_test.py: 一部だけ流れている（EvidencePolicyTests）。"
            "Run scripts/report_qnt_gaps_test.py in full from the runner that RUN_ELSEWHERE in"
            " scripts/select_fast_gates_inputs.py names for it, or drop it from RUN_ELSEWHERE so the fast gates run it",
            errors.getvalue(),
        )


if __name__ == "__main__":
    unittest.main()
