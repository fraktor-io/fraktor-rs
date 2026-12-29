#!/usr/bin/env python3
"""Resolve the Cargo test target of one test file and scope its output (#334).

Usage:
    uv run --with pyyaml python3 ledger/tools/cargo_test_target_test.py

A crate with `autotests = false` may compile `tests/<stem>.rs` as `mod <stem>;`
of a consolidated harness such as `tests/integration.rs`. The ledger runners
must then run `--test integration <stem>::` and read the module-qualified
result names as if the file were its own binary. `ConsolidatedHarness` runs
verify_red and verify_green with the real cargo on such a crate.
"""

import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from cargo_test_target import CargoTarget, resolve, scope_output
from ledger_test_runs import TEST_RUNS, TestRun
from mixed_completion_test_fixture import CompletionTest
from mixed_completion_test_workspace import MAIN, NODE, RESPONSE, UNFILLED, not_built, row, rust_tests, scala
from verify_red import parse_passed
from verify_red_test import write

CONSOLIDATED_MANIFEST = """[package]
name = "c"
version = "0.1.0"
edition = "2021"
autotests = false

[[test]]
name = "integration"
path = "tests/integration.rs"

[[test]]
name = "standalone_mbt_test"
path = "tests/standalone_mbt_test.rs"

[[test]]
name = "port_contract"
path = "tests/port_contract/main.rs"
"""

AUTOTESTS_MANIFEST = '[package]\nname = "c"\nversion = "0.1.0"\nedition = "2021"\n'

HARNESS = """//! Consolidated integration test harness.

mod support {
  mod helper;
}

mod coroner_spec;
#[cfg(unix)]
mod unix_only_spec;
"""

CONSOLIDATED_RUN = """running 4 tests
test coroner_spec::reports_deadlock ... ok
test coroner_spec::tests::reports_nothing ... ok
test xcoroner_spec::other_module ... FAILED
test coroner_spec::slow_case ... ignored

failures:

---- xcoroner_spec::other_module stdout ----
panicked

test result: FAILED. 2 passed; 1 failed; 1 ignored; 0 measured; 9 filtered out; finished in 0.01s
"""


class Crate:
    def __init__(self, root: Path, manifest: str, files: dict[str, str]):
        self.dir = root / "crates" / "c"
        for path, text in {"Cargo.toml": manifest, **files}.items():
            (self.dir / path).parent.mkdir(parents=True, exist_ok=True)
            (self.dir / path).write_text(text, encoding="utf-8")

    def resolve(self, relative: str) -> CargoTarget:
        return resolve(self.dir / relative)


class ResolveTest(unittest.TestCase):
    def crate(self, manifest: str, files: dict[str, str]) -> Crate:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        return Crate(Path(temporary.name), manifest, files)

    def consolidated(self) -> Crate:
        return self.crate(
            CONSOLIDATED_MANIFEST,
            {
                "tests/integration.rs": HARNESS,
                "tests/coroner_spec.rs": "#[test]\nfn reports_deadlock() {}\n",
                "tests/unix_only_spec.rs": "\n",
                "tests/support/helper.rs": "\n",
                "tests/standalone_mbt_test.rs": "\n",
                "tests/port_contract/main.rs": "mod lock_contract;\n",
                "tests/port_contract/lock_contract.rs": "\n",
                "tests/orphan_spec.rs": "\n",
            },
        )

    def test_module_of_a_consolidated_harness_runs_the_harness_with_a_module_filter(self):
        target = self.consolidated().resolve("tests/coroner_spec.rs")
        self.assertEqual(target, CargoTarget("integration", "coroner_spec"))
        self.assertEqual(target.command("c"), ["cargo", "test", "-p", "c", "--test", "integration", "coroner_spec::"])

    def test_module_declared_after_an_attribute_is_found(self):
        self.assertEqual(
            self.consolidated().resolve("tests/unix_only_spec.rs"), CargoTarget("integration", "unix_only_spec")
        )

    def test_module_of_a_directory_harness_is_found(self):
        self.assertEqual(
            self.consolidated().resolve("tests/port_contract/lock_contract.rs"),
            CargoTarget("port_contract", "lock_contract"),
        )

    def test_standalone_test_target_keeps_running_its_own_binary(self):
        target = self.consolidated().resolve("tests/standalone_mbt_test.rs")
        self.assertEqual(target, CargoTarget("standalone_mbt_test"))
        self.assertEqual(target.command("c"), ["cargo", "test", "-p", "c", "--test", "standalone_mbt_test"])

    def test_autotests_crate_keeps_running_the_file_stem(self):
        crate = self.crate(AUTOTESTS_MANIFEST, {"tests/coroner_spec.rs": "\n", "tests/integration.rs": HARNESS})
        self.assertEqual(crate.resolve("tests/coroner_spec.rs"), CargoTarget("coroner_spec"))

    def test_file_in_no_target_keeps_the_stem_for_cargo_to_reject(self):
        self.assertEqual(self.consolidated().resolve("tests/orphan_spec.rs"), CargoTarget("orphan_spec"))

    def test_file_outside_any_crate_keeps_the_stem(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.assertEqual(resolve(Path(temporary.name) / "tests" / "s.rs"), CargoTarget("s"))


REPO_ROOT = Path(__file__).resolve().parents[2]
KERNEL_SRC = "crates/actor/kernel/src/kernel"
KERNEL_RUN = TEST_RUNS["crates/actor/kernel"]


class ResolveSourceTest(unittest.TestCase):
    """A file under `src/` runs in the lib test run of its crate (ledger_test_runs)."""

    def at_root(self, root: Path) -> None:
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(root)

    def crate(self, lib: str, manifest: str = AUTOTESTS_MANIFEST) -> Crate:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        crate = Crate(Path(temporary.name), manifest, {"src/lib.rs": lib, "src/a_test.rs": "\n"})
        self.at_root(Path(temporary.name))
        return crate

    def test_kernel_specs_of_the_ledger_run_through_kernel_source_tests(self):
        self.at_root(REPO_ROOT)
        for file, module in (
            (
                "collections/double_linked_list/list_spec_test.rs",
                "collections::double_linked_list::double_linked_list_value::tests::list_spec_test",
            ),
            ("collections/immutable_int_map/int_map_spec_test.rs", "collections::immutable_int_map::int_map_spec_test"),
            ("sync/system_message_list_spec_test.rs", "sync::atomic_list::tests::system_message_list_spec_test"),
        ):
            with self.subTest(file):
                command = resolve(f"{KERNEL_SRC}/{file}").command("fraktor-actor-kernel")
                self.assertEqual(
                    command,
                    [
                        *("cargo", "test", "--manifest-path", "tools/kernel-source-tests/Cargo.toml", "--lib"),
                        *("--no-default-features", "--features", "test-support,blocking-api"),
                        f"kernel_crate::kernel::{module}::",
                    ],
                )

    def test_bundle_integration_modules_keep_their_harness(self):
        self.at_root(REPO_ROOT)
        target = resolve("crates/actor/bundle/tests/frequency_sketch_spec.rs")
        self.assertEqual(target, CargoTarget("integration", "frequency_sketch_spec"))

    def test_source_file_of_another_crate_runs_its_own_lib_tests(self):
        target = self.crate("#[cfg(test)]\nmod a_test;\n").resolve("src/a_test.rs")
        self.assertEqual(target, CargoTarget("a_test", "a_test", TestRun(package="c")))
        self.assertEqual(target.command("c"), ["cargo", "test", "-p", "c", "--lib", "a_test::"])

    def test_source_file_that_no_module_path_or_no_run_reaches_keeps_the_stem(self):
        self.assertEqual(self.crate("\n").resolve("src/a_test.rs"), CargoTarget("a_test"))
        without_run = self.crate("#[cfg(test)]\nmod a_test;\n", AUTOTESTS_MANIFEST + "\n[lib]\ntest = false\n")
        self.assertEqual(without_run.resolve("src/a_test.rs"), CargoTarget("a_test"))

    def test_nested_module_results_read_as_the_file_own_binary(self):
        module = KERNEL_RUN.full_name(["kernel", "a"], "a_test")
        output = f"test {module}::one ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured\n"
        self.assertIn("test one ... ok", scope_output(0, output, module)[1].splitlines())


class ScopeOutputTest(unittest.TestCase):
    def test_module_results_read_as_the_file_own_binary(self):
        returncode, scoped = scope_output(101, CONSOLIDATED_RUN, "coroner_spec")
        self.assertEqual(returncode, 0)
        self.assertIn("test reports_deadlock ... ok", scoped.splitlines())
        self.assertIn("test tests::reports_nothing ... ok", scoped.splitlines())
        self.assertIn("test slow_case ... ignored", scoped.splitlines())
        self.assertNotIn("other_module ...", scoped)
        self.assertIn("test result: ok. 2 passed; 0 failed; 1 ignored; 0 measured;", scoped)
        self.assertNotIn("test result: FAILED", scoped)

    def test_module_failure_fails_the_scoped_run(self):
        output = CONSOLIDATED_RUN.replace("coroner_spec::slow_case ... ignored", "coroner_spec::slow_case ... FAILED")
        returncode, scoped = scope_output(101, output, "coroner_spec")
        self.assertEqual(returncode, 101)
        self.assertIn("test result: FAILED. 2 passed; 1 failed; 0 ignored;", scoped)

    def test_multiple_summaries_report_the_module_count_once(self):
        output = "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n\n"
        returncode, scoped = scope_output(101, output + CONSOLIDATED_RUN, "coroner_spec")
        self.assertEqual(returncode, 0)
        self.assertEqual(parse_passed(scoped), 2)

    def test_build_failure_is_kept_as_is(self):
        output = "error[E0425]: cannot find value `missing` in this scope\n"
        self.assertEqual(scope_output(101, output, "coroner_spec"), (101, output))

    def test_standalone_output_is_kept_as_is(self):
        self.assertEqual(scope_output(101, CONSOLIDATED_RUN, None), (101, CONSOLIDATED_RUN))


HARNESS_CRATE_MANIFEST = (
    '[package]\nname = "c"\nversion = "0.1.0"\nedition = "2021"\nautotests = false\n\n'
    '[[test]]\nname = "integration"\npath = "tests/integration.rs"\n'
)


class ConsolidatedHarness(CompletionTest):
    """The row's main file is `mod s;` of tests/integration.rs in an `autotests = false` crate.

    The `xs` module also matches the `s::` filter, so its test must not count for the row.
    """

    def test_module_of_the_harness_is_classified_and_completed(self):
        workspace = self.workspace(
            nodes=[row("unported", UNFILLED, not_built=[not_built("three")])],
            tests={
                MAIN: rust_tests("one", "two"),
                "crates/c/tests/xs.rs": rust_tests("one"),
                "crates/c/tests/integration.rs": "mod s;\nmod xs;\n",
            },
            originals={NODE: scala("one", "two", "three")},
        )
        write(workspace.root / "crates/c/Cargo.toml", HARNESS_CRATE_MANIFEST)
        classified = workspace.run("verify_red")
        self.assertEqual(classified["classification"], "already_green", classified)
        self.assertEqual(classified["passed"], 2, classified)
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (3, 2, 2))


if __name__ == "__main__":
    unittest.main()
