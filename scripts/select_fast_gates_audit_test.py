#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify GATE_INPUTS covers every file the fast-gate commands open (#2428).

select_fast_gates_closure_test.py checks that a change to code this test reads selects it.
"""

from __future__ import annotations

import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable
from fnmatch import fnmatchcase
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

from select_fast_gates import ledger_nodes_tests, python_tests  # noqa: E402
from select_fast_gates_inputs import GATE_INPUTS, LEDGER_NODES, LEDGER_NODES_TESTS  # noqa: E402
from select_fast_gates_ledger import ledger_path_matcher, ledger_registered_inputs, registered_mbt_inputs  # noqa: E402

AUDIT_HOOK_SOURCE = """import os, sys
from pathlib import Path

log_path = os.environ.get("FAST_GATE_AUDIT_LOG")
repo = Path(os.environ.get("FAST_GATE_AUDIT_REPO", ".")).resolve()
if log_path:
    seen = set()
    def _hook(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            try:
                rel = Path(os.fsdecode(args[0])).resolve().relative_to(repo).as_posix()
            except Exception:
                return
            if rel not in seen:
                seen.add(rel)
                with open(log_path, "a", encoding="utf-8") as handle:
                    handle.write(rel + "\\n")
    sys.addaudithook(_hook)
"""

# A path expression that names the ledger of this repository, not one of a fixture.
REAL_LEDGER = re.compile(
    r"""\b(?:REPO|ROOT|REPO_ROOT)\s*/\s*(?:"ledger"\s*/\s*"nodes\.yaml"|"ledger/nodes\.yaml"|LEDGER_NODES\b)"""
)

GATE_AUDIT_COMMANDS = (
    ("python", False, ("scripts/mbt_registry.py", "check")),
    ("python", False, ("scripts/check_mbt_gate.py", "--io-adaptor")),
    (
        "python",
        False,
        ("scripts/quint_lean_inventory.py", "--check", "docs/design/quint-lean-coverage.md", "--max-p", "4"),
    ),
    ("ledger", True, ("ledger/tools/pekko_baseline.py", "check-ledger", "--ledger", "ledger/nodes.yaml")),
    ("ledger", False, ("ledger/tools/pekko_baseline.py", "check-refs")),
    ("ledger", True, ("ledger/tools/relocate_nodes.py", "check")),
    ("ledger", True, ("ledger/tools/report_ledger_1to1.py", "check")),
    ("ledger", False, ("ledger/tools/spec_port_gaps_guard.py",)),
    ("ledger", True, ("scripts/check_pekko_differences.py",)),
    ("hygiene", False, ("scripts/check_ignored_tests.py",)),
    ("hygiene", False, ("scripts/check_typed_actor_context_tests.py",)),
    ("hygiene", False, ("scripts/check_direct_spin_mutex.py",)),
)


def uncovered_paths(
    gate: str,
    opened: list[str],
    gate_inputs: dict[str, tuple[str, ...]] = GATE_INPUTS,
    ledger_matcher: Callable[[str], bool] | None = None,
    mbt_inputs: frozenset[str] = frozenset(),
) -> list[str]:
    """Return opened repo paths that neither the static patterns nor the gate's registry covers."""
    return sorted(
        {
            path
            for path in opened
            if not path.startswith((".git/", "pekko/"))
            and "/__pycache__/" not in f"/{path}"
            and not any(fnmatchcase(path, pattern) for pattern in gate_inputs[gate])
            and not (gate == "ledger" and ledger_matcher is not None and ledger_matcher(path))
            and not (gate == "python" and path in mbt_inputs)
        }
    )


class LedgerNodesTestsTest(unittest.TestCase):
    """`check_fast_gates.sh --docs-only` runs every python test that reads the real ledger."""

    def test_the_list_is_exactly_the_python_tests_that_name_the_real_ledger(self) -> None:
        readers = {
            test.path
            for test in python_tests(REPO)
            if REAL_LEDGER.search((REPO / test.path).read_text(encoding="utf-8"))
        }
        self.assertEqual(sorted(LEDGER_NODES_TESTS), sorted(readers))
        self.assertEqual([test.path for test in ledger_nodes_tests(REPO)], sorted(readers))

    def test_the_pattern_tells_the_real_ledger_from_a_fixture(self) -> None:
        for text in ('REPO / "ledger" / "nodes.yaml"', 'REPO_ROOT / "ledger/nodes.yaml"', "str(REPO / LEDGER_NODES)"):
            self.assertRegex(text, REAL_LEDGER)
        for text in ('root / "ledger" / "nodes.yaml"', 'Path(tmp) / "nodes.yaml"', 'REPO / "ledger" / "other.yaml"'):
            self.assertNotRegex(text, REAL_LEDGER)


class FastGateInputsAuditTest(unittest.TestCase):
    def test_gate_commands_opened_files_are_covered_by_gate_inputs(self) -> None:
        has_yaml = importlib.util.find_spec("yaml") is not None
        ledger_matcher = ledger_path_matcher(REPO / LEDGER_NODES)
        mbt_inputs = frozenset(registered_mbt_inputs(REPO))
        with tempfile.TemporaryDirectory() as tmp:
            hook_dir = Path(tmp)
            (hook_dir / "sitecustomize.py").write_text(AUDIT_HOOK_SOURCE, encoding="utf-8")
            base_pypath = os.environ.get("PYTHONPATH", "")
            pypath = f"{hook_dir}{os.pathsep}{base_pypath}" if base_pypath else str(hook_dir)
            for gate, needs_yaml, argv in GATE_AUDIT_COMMANDS:
                with self.subTest(gate=gate, command=" ".join(argv)):
                    log_file = hook_dir / "opened.log"
                    log_file.unlink(missing_ok=True)
                    cmd = (
                        ["uv", "run", "--with", "pyyaml", "python3", *argv]
                        if needs_yaml and not has_yaml
                        else [sys.executable, *argv]
                    )
                    env = {
                        **os.environ,
                        "PYTHONPATH": pypath,
                        "FAST_GATE_AUDIT_LOG": str(log_file),
                        "FAST_GATE_AUDIT_REPO": str(REPO),
                    }
                    result = subprocess.run(cmd, cwd=REPO, env=env, capture_output=True, text=True, timeout=180)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    opened = log_file.read_text(encoding="utf-8").splitlines() if log_file.exists() else []
                    uncovered = uncovered_paths(gate, opened, ledger_matcher=ledger_matcher, mbt_inputs=mbt_inputs)
                    self.assertEqual(
                        uncovered,
                        [],
                        f"{' '.join(argv)} opened files missing from GATE_INPUTS[{gate!r}]: {uncovered[:10]}",
                    )

    def test_ledger_block_flow_and_dotted_forms_select_the_same_inputs(self) -> None:
        block = (
            "nodes:\n"
            "- id: a\n"
            "  rust:\n"
            "    test_file: crates/a/tests/a_spec.rs\n"
            "    cases_outside_test_file:\n"
            "    - case: x\n"
            "      file: crates/b/src/kernel/x_test.rs\n"
            "      test: y\n"
            "  cases:\n"
            "    carried:\n"
            "    - name: z\n"
            "      rust_test: crates/c/tests/c_spec.rs\n"
        )
        flow = (
            "nodes:\n"
            "- id: a\n"
            "  rust: {test_file: crates/a/tests/a_spec.rs,"
            " cases_outside_test_file: [{case: x, file: crates/b/src/kernel/x_test.rs, test: y}]}\n"
            "  cases: {carried: [{name: z, rust_test: 'crates/c/tests/c_spec.rs'}]}\n"
        )
        dotted = block.replace(": crates/", ": ./crates/")
        expected = (
            {"crates/a/tests/a_spec.rs", "crates/b/src/kernel/x_test.rs", "crates/c/tests/c_spec.rs"},
            ("crates/b/src/*.rs",),
        )
        with tempfile.TemporaryDirectory() as tmp:
            for name, text in (("block", block), ("flow", flow), ("dotted", dotted)):
                with self.subTest(form=name):
                    ledger = Path(tmp) / f"{name}.yaml"
                    ledger.write_text(text, encoding="utf-8")
                    self.assertEqual(ledger_registered_inputs(ledger), expected)

    def test_unparsable_ledger_selects_ledger_for_any_crate_rust_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "nodes.yaml"
            ledger.write_text("nodes:\n- id: [unclosed\n", encoding="utf-8")
            matches = ledger_path_matcher(ledger)
            self.assertTrue(matches("crates/any/src/lib.rs"))
            self.assertFalse(matches("docs/readme.md"))

    def test_without_pyyaml_reads_the_ledger_through_uv(self) -> None:
        child = (
            "import json, sys; sys.modules['yaml'] = None; sys.path.insert(0, sys.argv[1]); "
            "from pathlib import Path; import select_fast_gates_ledger as s; "
            "exact, globs = s.ledger_registered_inputs(Path(sys.argv[2])); "
            "print(json.dumps([sorted(exact), list(globs)]))"
        )
        result = subprocess.run(
            [sys.executable, "-c", child, str(SCRIPTS), str(REPO / LEDGER_NODES)],
            cwd=REPO,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        exact, globs = json.loads(result.stdout)
        self.assertEqual((set(exact), tuple(globs)), ledger_registered_inputs(REPO / LEDGER_NODES))
        self.assertTrue(exact, "the real ledger registers Rust files")

    def test_without_pyyaml_and_a_failing_uv_falls_back_to_every_crate_rust_file(self) -> None:
        child = (
            "import json, sys; sys.modules['yaml'] = None; sys.path.insert(0, sys.argv[1]); "
            "from pathlib import Path; import select_fast_gates_ledger as s; "
            "exact, globs = s.ledger_registered_inputs(Path(sys.argv[2])); "
            "print(json.dumps([sorted(exact), list(globs)]))"
        )
        with tempfile.TemporaryDirectory() as tmp:
            failing_uv = Path(tmp) / "uv"
            failing_uv.write_text("#!/bin/sh\necho offline >&2\nexit 1\n", encoding="utf-8")
            failing_uv.chmod(0o755)
            result = subprocess.run(
                [sys.executable, "-c", child, str(SCRIPTS), str(REPO / LEDGER_NODES)],
                cwd=REPO,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
                env={**os.environ, "PATH": f"{tmp}{os.pathsep}{os.environ['PATH']}"},
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), [[], ["crates/*.rs"]])
        self.assertIn("offline", result.stderr)

    def select_crate_only_change_with_uv(
        self, uv_body: str, pre_fix_parse: bool = False
    ) -> subprocess.CompletedProcess[str]:
        """Select gates for a crates-only change on a python3 without PyYAML, with `uv` stubbed by uv_body (#2495)."""
        child = (
            "import json, sys; sys.modules['yaml'] = None; sys.path.insert(0, sys.argv[1]); "
            "import select_fast_gates as s, select_fast_gates_ledger as ledger; "
            "s.merge_base = lambda: 'base'; "
            "s.changed_paths = lambda base: {'crates/any/src/lib.rs', 'crates/any/specs/any.qnt'}; "
            "s.license_inputs_changed = lambda paths, base: False; "
            + (
                "ledger.parse_registered_inputs = lambda out: (lambda e, g: (set(e), tuple(g)))(*json.loads(out)); "
                if pre_fix_parse
                else ""
            )
            + "print(json.dumps(s.select_gates(False)))"
        )
        with tempfile.TemporaryDirectory() as tmp:
            uv = Path(tmp) / "uv"
            uv.write_text(f"#!/bin/sh\n{uv_body}\n", encoding="utf-8")
            uv.chmod(0o755)
            return subprocess.run(
                [sys.executable, "-c", child, str(SCRIPTS)],
                cwd=REPO,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
                env={**os.environ, "PATH": f"{tmp}{os.pathsep}{os.environ['PATH']}"},
            )

    def test_without_pyyaml_and_unreadable_uv_output_a_crate_change_selects_ledger(self) -> None:
        # The fake uv of local_rust_pause_guard_test.py exits 0 and prints nothing (#2495).
        for name, body in (
            ("silent", "exit 0"),
            ("not json", "echo oops"),
            ("wrong shape", "echo '[1, 2]'"),
            ("not a pair", "echo '[[]]'"),
        ):
            with self.subTest(uv=name):
                result = self.select_crate_only_change_with_uv(body)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("ledger", json.loads(result.stdout))
                self.assertIn("any crate Rust change selects ledger", result.stderr)

    def test_negative_control_pre_fix_parse_crashes_on_silent_uv(self) -> None:
        result = self.select_crate_only_change_with_uv("exit 0", pre_fix_parse=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("JSONDecodeError", result.stderr)

    def test_negative_control_rejects_missing_dynamic_ledger_matcher(self) -> None:
        exact, _ = ledger_registered_inputs(REPO / LEDGER_NODES)
        sample = min(exact)
        self.assertEqual(
            uncovered_paths("ledger", [sample], ledger_matcher=None),
            [sample],
            "broken configuration without dynamic ledger_matcher must report registered crate files as uncovered",
        )
        self.assertEqual(
            uncovered_paths("ledger", [sample], ledger_matcher=ledger_path_matcher(REPO / LEDGER_NODES)), []
        )


if __name__ == "__main__":
    unittest.main()
