#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The fixture runner checks Quint's exit status even after it writes an ITF."""

import io
import os
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import quint_fixtures  # noqa: E402
import quint_run_fixtures as runner  # noqa: E402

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

    def test_spec_copy_materializes_cross_crate_relative_imports(self):
        kernel_spec = self.root / "crates/actor/kernel/specs/interface/shared_contract.qnt"
        bundle_spec = self.root / "crates/actor/bundle/specs/interface/consumer_contract.qnt"
        kernel_spec.parent.mkdir(parents=True, exist_ok=True)
        bundle_spec.parent.mkdir(parents=True, exist_ok=True)
        kernel_spec.write_text("module shared_rules {\n  type Level = Error | Warning\n}\n")
        consumer_source = (
            'module consumer {\n  import shared_rules.* from "../../../kernel/specs/interface/shared_contract"\n}\n'
        )
        bundle_spec.write_text(consumer_source)
        cross_fixture = quint_fixtures.Fixture(
            spec="crates/actor/bundle/specs/interface/consumer_contract.qnt",
            out="crates/actor/bundle/tests/consumer_traces.json",
            runs=("initTest",),
            fields=("value",),
        )
        with runner.spec_copy(cross_fixture, consumer_source) as copied_spec:
            copied_text = copied_spec.read_text()
            self.assertIn('from "./__ext_import_0"', copied_text)
            imported_file = copied_spec.parent / "__ext_import_0.qnt"
            self.assertTrue(imported_file.is_file())
            self.assertIn("type Level = Error | Warning", imported_file.read_text())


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


class ViolationErrorsParallelTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for module in (runner, quint_fixtures):
            self.enterContext(patch.object(module, "ROOT", self.root))
        self.spec_source = "module example {\n  val a = 1\n  val b = 2\n  val c = 3\n}\n"
        (self.root / "example.qnt").write_text(self.spec_source)
        self.fixture = quint_fixtures.Fixture(
            spec="example.qnt",
            out="example_traces.json",
            runs=("initTest",),
            fields=("value",),
            mutants=(
                quint_fixtures.Mutant("m1", (("val a = 1", "val a = 10"),), violates=("termA", "actA")),
                quint_fixtures.Mutant("m2", (("val b = 2", "val b = 20"),), violates=("termB", "actB")),
                quint_fixtures.Mutant("m3", (("val c = 3", "val c = 30"),), violates=("termC", "actC")),
            ),
        )

    def test_fixture_jobs_parsing(self):
        with patch.object(os, "cpu_count", return_value=8):
            self.assertEqual(runner.fixture_jobs({}), 2)
        with patch.object(os, "cpu_count", return_value=1):
            self.assertEqual(runner.fixture_jobs({}), 1)
        with patch.object(os, "cpu_count", return_value=None):
            self.assertEqual(runner.fixture_jobs({}), 1)
        self.assertEqual(runner.fixture_jobs({"QUINT_FIXTURE_JOBS": "1"}), 1)
        self.assertEqual(runner.fixture_jobs({"QUINT_FIXTURE_JOBS": "2"}), 2)
        self.assertEqual(runner.fixture_jobs({"QUINT_FIXTURE_JOBS": "4"}), 4)
        for bad in ("", "0", "-1", "abc", "2.5"):
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                runner.fixture_jobs({"QUINT_FIXTURE_JOBS": bad})

    def test_parallel_violation_errors_match_serial_order_regardless_of_completion_order(self):
        # Complete later tasks before earlier ones using an event barrier.
        m3_done = threading.Event()

        def fake_failing_trace(_fixture, spec: Path, invariant: str) -> list[dict] | None:
            text = spec.read_text()
            if "val c = 30" in text:
                m3_done.set()
                return [{"mbt::actionTaken": "wrongC"}]
            if "val a = 10" in text:
                m3_done.wait(timeout=0.05)
                return None
            if "val b = 20" in text:
                return [{"mbt::actionTaken": "wrongB"}]
            return [{"mbt::actionTaken": "baselineBreak"}]

        with patch.object(runner, "failing_trace", side_effect=fake_failing_trace):
            serial = runner.violation_errors(self.fixture, jobs=1)
            m3_done.clear()
            parallel = runner.violation_errors(self.fixture, jobs=2)

        self.assertEqual(parallel, serial)
        self.assertEqual(len(parallel), 7)
        self.assertIn("invariant must hold, but fails after baselineBreak", parallel[0])
        self.assertIn("mutant m1 of example.qnt: invariant must fail after actA, but holds", parallel[1])
        self.assertIn("mutant m3 of example.qnt: termC must fail after actC, but fails after wrongC", parallel[-1])

    def test_parallel_violation_checks_use_isolated_temp_directories(self):
        barrier = threading.Barrier(2, timeout=2.0)
        seen_dirs: list[Path] = []
        active_dirs: set[Path] = set()
        collisions: list[Path] = []
        lock = threading.Lock()
        first_two = 0

        def fake_failing_trace(_fixture, spec: Path, invariant: str) -> list[dict] | None:
            nonlocal first_two
            parent = spec.parent
            with lock:
                if parent in active_dirs:
                    collisions.append(parent)
                active_dirs.add(parent)
                seen_dirs.append(parent)
                participate = first_two < 2
                first_two += 1
            if participate:
                barrier.wait()
            with lock:
                active_dirs.remove(parent)
            text = spec.read_text()
            if "val a = 10" in text:
                return [{"mbt::actionTaken": "actA"}]
            if "val b = 20" in text:
                return [{"mbt::actionTaken": "actB"}]
            if "val c = 30" in text:
                return [{"mbt::actionTaken": "actC"}]
            return None

        with patch.object(runner, "failing_trace", side_effect=fake_failing_trace):
            errors = runner.violation_errors(self.fixture, jobs=2)

        self.assertEqual(errors, [])
        self.assertEqual(collisions, [])
        self.assertEqual(len(seen_dirs), 7)
        self.assertEqual(len(set(seen_dirs)), 7)


class TimingTest(unittest.TestCase):
    def test_timing_line_gives_whole_milliseconds_and_tenths_of_seconds(self):
        self.assertEqual(runner.timing_line("fsm_timing", 459_087_654_321), "[fixture] fsm_timing: 459087ms (459.0s)")
        self.assertEqual(runner.timing_line("tiny", 999_999), "[fixture] tiny: 0ms (0.0s)")
        self.assertEqual(runner.timing_line("mid", 12_345_000_000), "[fixture] mid: 12345ms (12.3s)")

    def test_main_prints_one_timing_line_per_fixture_in_order(self):
        fixtures = {"alpha": FIXTURE, "beta": FIXTURE}
        clock = iter([0, 1_500_000_000, 2_000_000_000, 2_250_000_000])
        out = io.StringIO()
        with (
            patch.object(runner, "load_fixtures", return_value=fixtures),
            patch.object(quint_fixtures.Fixture, "outputs", return_value=[]),
            patch.object(runner, "violation_errors", return_value=[]),
            patch.object(runner.time, "monotonic_ns", side_effect=lambda: next(clock)),
            redirect_stdout(out),
        ):
            status = runner.main(["alpha", "beta"])
        self.assertEqual(status, 0)
        self.assertEqual(
            out.getvalue().splitlines(),
            ["[fixture] alpha: 1500ms (1.5s)", "[fixture] beta: 250ms (0.2s)"],
        )


if __name__ == "__main__":
    unittest.main()
