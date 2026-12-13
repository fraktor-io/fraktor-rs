#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The fixture runner checks Quint's exit status even after it writes an ITF."""

import io
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch

import quint_fixtures
import quint_run_fixtures as runner

SOURCE = "module example {\n  run initTest = init\n}\n"
TRACE = '{"states":[{"value":1}]}'
FIXTURE = quint_fixtures.Fixture(
    spec="example.qnt",
    out="example_traces.json",
    runs=("initTest",),
    fields=("value",),
    mutants=(quint_fixtures.Mutant("changed", (("initTest = init", "initTest = changed"),)),),
)
BASELINE = '{\n"initTest":[{"action":"init","value":1}]\n}\n'
MUTANT = '{\n"initTest":[{"action":"changed","value":1}]\n}\n'


class GenerateTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for module in (runner, quint_fixtures):
            self.enterContext(patch.object(module, "ROOT", self.root))
        (self.root / FIXTURE.spec).write_text(SOURCE)
        self.quint = self.root / "node_modules/.bin/quint"
        self.quint.parent.mkdir(parents=True)

    def install_quint(self, status, diagnostic=""):
        self.quint.write_text(
            f"#!{sys.executable}\n"
            "from pathlib import Path\n"
            "import sys\n"
            "for arg in sys.argv[1:]:\n"
            "    if arg.startswith('--out-itf='):\n"
            f"        Path(arg.split('=', 1)[1].replace('{{test}}', 'initTest')).write_text({TRACE!r})\n"
            f"print({diagnostic!r}, file=sys.stderr, end='')\n"
            f"sys.exit({status})\n"
        )
        self.quint.chmod(0o755)

    def test_mutant_reports_an_unexpected_exit_after_writing_itf(self):
        self.install_quint(91, "Quint stopped after writing the ITF\n")
        _, source, runs, mutant = FIXTURE.outputs()[1]
        with self.assertRaises(SystemExit) as failure:
            runner.generate(FIXTURE, source, runs, mutant)
        message = str(failure.exception)
        self.assertIn("example.qnt", message)
        self.assertIn("changed", message)
        self.assertIn("91", message)
        self.assertIn("Quint stopped after writing the ITF", message)

    def test_mutant_can_generate_a_trace_after_a_test_failure(self):
        self.install_quint(1, "error: Tests failed\n")
        _, source, runs, mutant = FIXTURE.outputs()[1]
        self.assertEqual(runner.generate(FIXTURE, source, runs, mutant), MUTANT)

    def test_successful_mutant_is_compared_with_its_saved_trace(self):
        self.install_quint(0)
        path, _, _, _ = FIXTURE.outputs()[1]
        (self.root / FIXTURE.out).write_text(BASELINE)
        path.write_text(MUTANT)
        with patch.object(runner, "load_fixtures", return_value={"example": FIXTURE}):
            self.assertEqual(runner.main(["--check"]), 0)
            path.write_text(BASELINE)
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                self.assertEqual(runner.main(["--check"]), 1)
        self.assertIn(f"{path.name} differs from {FIXTURE.spec}", stderr.getvalue())

    def test_first_step_missing_fields_fails_explicitly(self):
        self.quint.write_text(
            f"#!{sys.executable}\n"
            "from pathlib import Path\n"
            "import sys\n"
            "for arg in sys.argv[1:]:\n"
            "    if arg.startswith('--out-itf='):\n"
            "        Path(arg.split('=', 1)[1].replace('{test}', 'initTest')).write_text('{\"states\":[{}]}')\n"
            "sys.exit(0)\n"
        )
        self.quint.chmod(0o755)
        _, source, runs, mutant = FIXTURE.outputs()[0]
        with self.assertRaises(SystemExit) as failure:
            runner.generate(FIXTURE, source, runs, mutant)
        self.assertIn("missing required fields", str(failure.exception))

    def test_subsequent_step_missing_fields_reuses_previous_state(self):
        two_step_source = "module example {\n  run initTest = init.then(stepFail)\n}\n"
        (self.root / FIXTURE.spec).write_text(two_step_source)
        self.quint.write_text(
            f"#!{sys.executable}\n"
            "from pathlib import Path\n"
            "import sys\n"
            "for arg in sys.argv[1:]:\n"
            "    if arg.startswith('--out-itf='):\n"
            "        Path(arg.split('=', 1)[1].replace('{test}', 'initTest')).write_text("
            '\'{"states":[{"value":1},{}]}\')\n'
            "sys.exit(0)\n"
        )
        self.quint.chmod(0o755)
        self.assertEqual(
            runner.generate(FIXTURE, two_step_source, FIXTURE.runs, None),
            '{\n"initTest":[{"action":"init","value":1},{"action":"stepFail","value":1}]\n}\n',
        )


class ViolationErrorsTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for module in (runner, quint_fixtures):
            self.enterContext(patch.object(module, "ROOT", self.root))
        self.fixture = quint_fixtures.Fixture(
            spec="example.qnt",
            out="example_traces.json",
            runs=("initTest",),
            fields=("value",),
            mutants=(
                quint_fixtures.Mutant(
                    name="bad_step", edits=(("initTest = init", "initTest = bad"),), violates=("termA", "readFrame")
                ),
            ),
        )
        (self.root / self.fixture.spec).write_text(SOURCE)
        self.quint = self.root / "node_modules/.bin/quint"
        self.quint.parent.mkdir(parents=True)

    def install_quint_run(self, responses: dict[tuple[bool, str], tuple[int, str, str | None]]):
        """Fake `quint run` keyed by (is_mutated, invariant_name) -> (rc, stdout, itf_json)."""
        self.quint.write_text(
            f"#!{sys.executable}\n"
            "import json, sys\n"
            "from pathlib import Path\n"
            f"RESPONSES = {responses!r}\n"
            "inv = next(a.split('=', 1)[1] for a in sys.argv[1:] if a.startswith('--invariant='))\n"
            "itf = next(a.split('=', 1)[1] for a in sys.argv[1:] if a.startswith('--out-itf='))\n"
            "spec = Path(sys.argv[-1]).read_text()\n"
            "is_mutated = 'initTest = bad' in spec\n"
            "rc, out, payload = RESPONSES[(is_mutated, inv)]\n"
            "if payload is not None:\n"
            "    Path(itf).write_text(payload)\n"
            "print(out)\n"
            "sys.exit(rc)\n"
        )
        self.quint.chmod(0o755)

    def test_accepts_when_term_fails_at_same_first_state_as_invariant(self):
        trace = '{"states":[{"value":0,"mbt::actionTaken":"init"},{"value":1,"mbt::actionTaken":"readFrame"}]}'
        self.install_quint_run(
            {
                (False, "invariant"): (0, "[ok] No violation found", None),
                (True, "invariant"): (1, "[violation] Found an issue", trace),
                (True, "termA"): (1, "[violation] Found an issue", trace),
            }
        )
        self.assertEqual(runner.violation_errors(self.fixture), [])

    def test_rejects_when_term_fails_at_later_step_with_same_action(self):
        inv_trace = '{"states":[{"value":0,"mbt::actionTaken":"init"},{"value":1,"mbt::actionTaken":"readFrame"}]}'
        term_trace = (
            '{"states":[{"value":0,"mbt::actionTaken":"init"},'
            '{"value":1,"mbt::actionTaken":"readFrame"},'
            '{"value":2,"mbt::actionTaken":"readFrame"}]}'
        )
        self.install_quint_run(
            {
                (False, "invariant"): (0, "[ok] No violation found", None),
                (True, "invariant"): (1, "[violation] Found an issue", inv_trace),
                (True, "termA"): (1, "[violation] Found an issue", term_trace),
            }
        )
        errors = runner.violation_errors(self.fixture)
        self.assertEqual(len(errors), 1)
        self.assertIn("termA", errors[0])
        self.assertIn("different state", errors[0])

    def test_rejects_when_term_fails_at_same_step_count_but_different_state(self):
        inv_trace = '{"states":[{"value":0,"mbt::actionTaken":"init"},{"value":1,"mbt::actionTaken":"readFrame"}]}'
        term_trace = '{"states":[{"value":0,"mbt::actionTaken":"init"},{"value":99,"mbt::actionTaken":"readFrame"}]}'
        self.install_quint_run(
            {
                (False, "invariant"): (0, "[ok] No violation found", None),
                (True, "invariant"): (1, "[violation] Found an issue", inv_trace),
                (True, "termA"): (1, "[violation] Found an issue", term_trace),
            }
        )
        errors = runner.violation_errors(self.fixture)
        self.assertEqual(len(errors), 1)
        self.assertIn("termA", errors[0])
        self.assertIn("different state", errors[0])


if __name__ == "__main__":
    unittest.main()
