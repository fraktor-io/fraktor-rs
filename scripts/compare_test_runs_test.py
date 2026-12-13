#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/compare_test_runs.py.

Usage:
    python3 scripts/compare_test_runs_test.py
"""

from __future__ import annotations

import contextlib
import io
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from compare_test_runs import (  # noqa: E402
    Mapping,
    Place,
    Ran,
    compare_runs,
    compare_sources,
    main,
    parse_log,
    read_map,
    scan_sources,
    sources_at,
)
from compare_test_runs_log import QUIET  # noqa: E402


def log(*lines: str, job: str = "check", step: str = "cargo test") -> str:
    return "\n".join(f"{job}\t{step}\t2026-12-04T04:33:36.4766449Z {line}" for line in lines)


LIB = "Running unittests src/lib.rs (target/debug/build/fraktor-actor/cf5510575ed97eeb/out/fraktor_actor-cf5510575ed97eeb)"
SPEC = "Running tests/actor_ref_spec.rs (target/debug/build/fraktor-actor/2522080f8f3f6343/out/actor_ref_spec-2522080f8f3f6343)"


class ParseLogTest(unittest.TestCase):
    def test_reads_each_test_with_its_binary_and_status(self) -> None:
        parsed = parse_log(
            log(
                "     " + LIB,
                "running 2 tests",
                "test kernel::a::tests::first ... ok",
                "test kernel::a::tests::second ... ignored, needs a network",
                "test result: ok. 1 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.01s",
            )
        )
        self.assertEqual(
            parsed.tests,
            [
                Ran("check", "cargo test", "unittests src/lib.rs [fraktor_actor]", "kernel::a::tests::first", "ok"),
                Ran(
                    "check", "cargo test", "unittests src/lib.rs [fraktor_actor]", "kernel::a::tests::second", "ignored"
                ),
            ],
        )
        self.assertEqual(parsed.mismatches, [])

    def test_a_running_line_that_comes_after_its_tests_still_names_them(self) -> None:
        # Cargo's stderr and libtest's stdout reach the log out of order.
        parsed = parse_log(
            log(
                "running 1 test",
                "test first ... ok",
                "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s",
                "     " + LIB,
                "     " + SPEC,
                "running 1 test",
                "test second ... ok",
                "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s",
            )
        )
        self.assertEqual(
            [(test.binary, test.test) for test in parsed.tests],
            [("unittests src/lib.rs [fraktor_actor]", "first"), ("tests/actor_ref_spec.rs [actor_ref_spec]", "second")],
        )

    def test_a_status_split_from_its_name_by_captured_output_is_kept(self) -> None:
        parsed = parse_log(
            log(
                SPEC,
                "running 3 tests",
                "test kill ... [WARN] [pekko://T/user/$7] received dead letter",
                "ok",
                "[INFO] [pekko://T/user/$7] Message was not delivered",
                "test glued ... ok[ERROR] [pekko://T/user/$27] Kill",
                "test plain ... FAILED",
                "test result: FAILED. 2 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.10s",
            )
        )
        self.assertEqual(
            [(test.test, test.status) for test in parsed.tests], [("kill", "ok"), ("glued", "ok"), ("plain", "FAILED")]
        )
        self.assertEqual(parsed.mismatches, [])

    def test_a_block_that_disagrees_with_libtest_is_a_mismatch(self) -> None:
        parsed = parse_log(
            log(
                SPEC,
                "running 2 tests",
                "test lost ... [WARN] the status never comes",
                "test kept ... ok",
                "test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s",
            )
        )
        self.assertEqual(
            parsed.mismatches,
            [
                (
                    "check",
                    "cargo test",
                    "tests/actor_ref_spec.rs [actor_ref_spec]",
                    "1 passed, 0 failed, 0 ignored",
                    "2 passed, 0 failed, 0 ignored",
                )
            ],
        )

    def test_captured_output_that_takes_a_failed_status_is_a_mismatch(self) -> None:
        # The test printed a line that reads "ok" before libtest's "FAILED".
        parsed = parse_log(
            log(
                SPEC,
                "running 1 test",
                "test broken ... [WARN] about to fail",
                "ok",
                "FAILED",
                "test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s",
            )
        )
        self.assertEqual(
            parsed.mismatches,
            [
                (
                    "check",
                    "cargo test",
                    "tests/actor_ref_spec.rs [actor_ref_spec]",
                    "1 passed, 0 failed, 0 ignored",
                    "0 passed, 1 failed, 0 ignored",
                )
            ],
        )

    def test_windows_paths_name_the_same_binary(self) -> None:
        parsed = parse_log(
            log(
                r"Running unittests src\lib.rs (target\debug\build\fraktor-actor/3d315a8bb7f05039\out\fraktor_actor-3d315a8bb7f05039.exe)",
                "running 1 test",
                "test adaptor::windows_adapter::tests::reads ... ok",
                "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s",
                job="windows",
            )
        )
        self.assertEqual(parsed.tests[0].binary, "unittests src/lib.rs [fraktor_actor]")

    def test_doc_tests_drop_the_line_number(self) -> None:
        parsed = parse_log(
            log(
                "   Doc-tests fraktor_actor",
                "running 1 test",
                "test crates/fraktor-actor/src/kernel/a.rs - kernel::a::A (line 64) ... ok",
                "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s",
            )
        )
        self.assertEqual(
            (parsed.tests[0].binary, parsed.tests[0].test),
            ("doc [fraktor_actor]", "crates/fraktor-actor/src/kernel/a.rs - kernel::a::A"),
        )

    def test_a_quiet_step_is_compared_by_its_counts(self) -> None:
        parsed = parse_log(
            log(
                "running 12 tests",
                "............",
                "test result: ok. 11 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s",
                step="syn-check tests",
            )
        )
        self.assertEqual(Counter(test.status for test in parsed.tests), Counter({"ok": 11, "ignored": 1}))
        self.assertEqual({test.test for test in parsed.tests}, {QUIET})

    def test_steps_keep_their_own_binaries(self) -> None:
        text = "\n".join(
            [
                log(SPEC, step="first"),
                log("running 1 test", "test a ... ok", step="second"),
                log("running 1 test", "test b ... ok", step="first"),
                log(LIB, step="second"),
                log(
                    "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s",
                    step="first",
                ),
                log(
                    "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s",
                    step="second",
                ),
            ]
        )
        parsed = parse_log(text)
        self.assertEqual(
            {(test.step, test.binary, test.test) for test in parsed.tests},
            {
                ("first", "tests/actor_ref_spec.rs [actor_ref_spec]", "b"),
                ("second", "unittests src/lib.rs [fraktor_actor]", "a"),
            },
        )


def ran(binary: str, test: str, status: str = "ok", step: str = "cargo test") -> Ran:
    return Ran("check", step, binary, test, status)


LIB_BINARY = "unittests src/lib.rs [fraktor_actor]"


class CompareRunsTest(unittest.TestCase):
    def test_a_test_that_did_not_run_after_fails(self) -> None:
        diff = compare_runs([ran(LIB_BINARY, "a"), ran(LIB_BINARY, "b")], [ran(LIB_BINARY, "a")], [])
        self.assertEqual(diff.missing, Counter({("check", "cargo test", f"{LIB_BINARY}::b"): 1}))
        self.assertTrue(diff.failed)

    def test_a_moved_test_counts_under_its_new_name(self) -> None:
        moved = Mapping(f"{LIB_BINARY}::adaptor::x::tests::sends", "tests/x_spec.rs [x_spec]::sends")
        diff = compare_runs(
            [ran(LIB_BINARY, "adaptor::x::tests::sends")], [ran("tests/x_spec.rs [x_spec]", "sends")], [moved]
        )
        self.assertFalse(diff.failed)
        self.assertEqual((diff.missing, diff.added, diff.changed), (Counter(), Counter(), []))

    def test_a_prefix_maps_a_whole_module(self) -> None:
        moved = Mapping(f"{LIB_BINARY}::adaptor::*", "unittests src/lib.rs [fraktor_actor_adaptor_std]::adaptor::*")
        diff = compare_runs(
            [ran(LIB_BINARY, "adaptor::a::tests::one"), ran(LIB_BINARY, "kernel::b::tests::two")],
            [
                ran("unittests src/lib.rs [fraktor_actor_adaptor_std]", "adaptor::a::tests::one"),
                ran(LIB_BINARY, "kernel::b::tests::two"),
            ],
            [moved],
        )
        self.assertFalse(diff.failed)

    def test_a_test_moved_to_another_job_and_step_counts_there(self) -> None:
        kernel = "unittests src/lib.rs [kernel_source_tests]"
        place = Place(
            "check",
            "cargo test",
            "kernel-no-std",
            "unit tests",
            Mapping(f"{LIB_BINARY}::kernel::*", f"{kernel}::kernel_crate::kernel::*"),
        )
        before = [ran(LIB_BINARY, "kernel::a::tests::one"), ran(LIB_BINARY, "adaptor::b::tests::two")]
        moved = Ran("kernel-no-std", "unit tests", kernel, "kernel_crate::kernel::a::tests::one", "ok")
        diff = compare_runs(before, [moved, ran(LIB_BINARY, "adaptor::b::tests::two")], [], [place])
        self.assertFalse(diff.failed)
        self.assertEqual((diff.missing, diff.added, diff.changed), (Counter(), Counter(), []))
        stayed = compare_runs(
            before,
            [ran(kernel, "kernel_crate::kernel::a::tests::one"), ran(LIB_BINARY, "adaptor::b::tests::two")],
            [],
            [place],
        )
        self.assertEqual(
            stayed.missing,
            Counter({("kernel-no-std", "unit tests", f"{kernel}::kernel_crate::kernel::a::tests::one"): 1}),
        )

    def test_a_passing_test_that_no_longer_passes_fails(self) -> None:
        diff = compare_runs([ran(LIB_BINARY, "a")], [ran(LIB_BINARY, "a", "ignored")], [])
        self.assertEqual(diff.changed, [("check", "cargo test", f"{LIB_BINARY}::a", "ok", "ignored")])
        self.assertEqual(diff.missing, Counter())
        self.assertTrue(diff.failed)

    def test_a_test_that_starts_passing_does_not_fail(self) -> None:
        diff = compare_runs([ran(LIB_BINARY, "a", "FAILED")], [ran(LIB_BINARY, "a")], [])
        self.assertFalse(diff.failed)

    def test_an_added_test_does_not_fail(self) -> None:
        diff = compare_runs([ran(LIB_BINARY, "a")], [ran(LIB_BINARY, "a"), ran(LIB_BINARY, "b")], [])
        self.assertFalse(diff.failed)
        self.assertEqual(diff.added, Counter({("check", "cargo test", f"{LIB_BINARY}::b"): 1}))

    def test_the_same_name_in_two_steps_is_two_tests(self) -> None:
        diff = compare_runs(
            [ran(LIB_BINARY, "a", step="cargo test"), ran(LIB_BINARY, "a", step="quint-connect MBT")],
            [ran(LIB_BINARY, "a", step="cargo test")],
            [],
        )
        self.assertEqual(diff.missing, Counter({("check", "quint-connect MBT", f"{LIB_BINARY}::a"): 1}))

    def test_fewer_quiet_tests_fail(self) -> None:
        diff = compare_runs([ran(QUIET, QUIET)] * 3, [ran(QUIET, QUIET)] * 2, [])
        self.assertTrue(diff.failed)


class MapFileTest(unittest.TestCase):
    def write(self, text: str) -> Path:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "map.tsv"
        path.write_text(text, encoding="utf-8")
        return path

    def test_reads_both_kinds_and_skips_comments(self) -> None:
        maps = read_map(self.write("# moved in S6a\n\nran\told\tnew\nsource\ta.rs::f\tb.rs::f\n"))
        self.assertEqual(maps, {"ran": [Mapping("old", "new")], "source": [Mapping("a.rs::f", "b.rs::f")], "place": []})

    def test_reads_a_test_that_moved_to_another_job_and_step(self) -> None:
        maps = read_map(self.write("place\tcheck\tcargo test\told::*\tkernel-no-std\tunit tests\tnew::*\n"))
        self.assertEqual(
            maps["place"], [Place("check", "cargo test", "kernel-no-std", "unit tests", Mapping("old::*", "new::*"))]
        )

    def test_rejects_a_place_line_without_both_places(self) -> None:
        with self.assertRaises(ValueError):
            read_map(self.write("place\tcheck\told\tnew\n"))

    def test_rejects_an_unknown_kind(self) -> None:
        with self.assertRaises(ValueError):
            read_map(self.write("moved\told\tnew\n"))

    def test_rejects_a_prefix_on_one_side_only(self) -> None:
        with self.assertRaises(ValueError):
            read_map(self.write("ran\told::*\tnew\n"))


class SourcesTest(unittest.TestCase):
    def test_counts_each_test_attribute_with_its_function(self) -> None:
        found = scan_sources(
            {
                "a_test.rs": "\n".join(
                    [
                        "#[test]",
                        "fn one() {}",
                        "#[test]",
                        "#[should_panic]",
                        "// a comment",
                        "fn two() {}",
                        "#[cfg(test)]",
                        "fn not_a_test() {}",
                        "  #[test]",
                        "  fn one() {}",
                        'const TEXT: &str = "#[test]";',
                    ]
                ),
                "b.rs": "macro_rules! t { ($name:ident) => {\n  #[test]\n  fn $name() {}\n} }",
            }
        )
        self.assertEqual(found, Counter({"a_test.rs::one": 2, "a_test.rs::two": 1, "b.rs::$name": 1}))

    def test_a_moved_function_is_not_missing(self) -> None:
        missing, added = compare_sources(
            Counter({"src/adaptor/x_test.rs::sends": 1, "src/adaptor/x_test.rs::idle": 1}),
            Counter({"tests/x_spec.rs::sends": 1, "src/adaptor/x_test.rs::idle": 1}),
            [Mapping("src/adaptor/x_test.rs::sends", "tests/x_spec.rs::sends")],
        )
        self.assertEqual((missing, added), (Counter(), Counter()))

    def test_reads_a_ref_without_a_checkout(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def git(*args: str) -> None:
                subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)

            git("init", "-q")
            (root / "a_test.rs").write_text("    #[test]\n    fn one() {}\n", encoding="utf-8")
            (root / "b.rs").write_text("fn no_tests() {}\n", encoding="utf-8")
            git("add", ".")
            git("-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "c")
            (root / "a_test.rs").write_text("", encoding="utf-8")
            self.assertEqual(scan_sources(sources_at("HEAD", root)), Counter({"a_test.rs::one": 1}))


class MainTest(unittest.TestCase):
    def test_runs_exits_nonzero_when_a_test_is_missing(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            before, after = Path(directory) / "before.log", Path(directory) / "after.log"
            result = "test result: ok. {} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s"
            before.write_text(
                log(SPEC, "running 2 tests", "test a ... ok", "test b ... ok", result.format(2)), encoding="utf-8"
            )
            after.write_text(log(SPEC, "running 1 test", "test a ... ok", result.format(1)), encoding="utf-8")
            with contextlib.redirect_stdout(io.StringIO()) as report:
                self.assertEqual(main(["runs", "--before-log", str(before), "--after-log", str(after)]), 1)
            self.assertIn("MISSING check / cargo test / tests/actor_ref_spec.rs [actor_ref_spec]::b", report.getvalue())
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(["runs", "--before-log", str(before), "--after-log", str(before)]), 0)

    def test_list_prints_each_selected_test_with_its_place(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            saved = Path(directory) / "run.log"
            result = "test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s"
            saved.write_text(log(SPEC, "running 2 tests", "test a ... ok", "test b ... ok", result), encoding="utf-8")
            with contextlib.redirect_stdout(io.StringIO()) as listed:
                self.assertEqual(
                    main(["list", "--log", str(saved), "--select", "tests/actor_ref_spec.rs [actor_ref_spec]::b"]), 0
                )
            self.assertEqual(listed.getvalue(), "check\tcargo test\ttests/actor_ref_spec.rs [actor_ref_spec]::b\tok\n")


if __name__ == "__main__":
    unittest.main()
