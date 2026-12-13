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


if __name__ == "__main__":
    unittest.main()
