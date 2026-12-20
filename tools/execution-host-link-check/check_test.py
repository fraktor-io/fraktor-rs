# SPDX-License-Identifier: Apache-2.0
"""Tests of check.py's reading of cargo's output and of the binaries' lines."""

import unittest
from pathlib import Path

import check
import deadline_rows
import link_common
import object_inspection

SYMBOL = "__fraktor_actor_port_execution_host_v0_0_0"

LLD_MISSING = f"""   Compiling link-check-user v0.0.0
error: linking with `cc` failed: exit status: 1
  |
  = note: rust-lld: error: undefined symbol: {SYMBOL}
          >>> referenced by lib.rs:68
"""
BFD_MISSING = f"""error: linking with `cc` failed: exit status: 1
  = note: /usr/bin/ld: kernel.o: in function `with_permit':
          lib.rs:68: undefined reference to `{SYMBOL}'
          collect2: error: ld returned 1 exit status
"""
LD64_MISSING = f"""error: linking with `cc` failed: exit status: 1
  = note: Undefined symbols for architecture arm64:
            "_{SYMBOL}", referenced from:
          ld: symbol(s) not found for architecture arm64
"""
LLD_DUPLICATE = f"""error: linking with `rust-lld` failed: exit status: 1
  = note: rust-lld: error: duplicate symbol: {SYMBOL}
"""
BFD_DUPLICATE = f"""error: linking with `cc` failed: exit status: 1
  = note: /usr/bin/ld: b.o: multiple definition of `{SYMBOL}'; a.o: first defined here
"""
LD64_DUPLICATE = f"""error: linking with `cc` failed: exit status: 1
  = note: duplicate symbol '_{SYMBOL}' in:
              a.o
              b.o
          ld: 1 duplicate symbols
"""
LINKS_CONFLICT = """error: failed to select a version for `fraktor-actor`.
    ... required by package `link-check-two-bundles v0.0.0`
versions that meet the requirements `*` are: 0.1.0

package `fraktor-actor` links to the native library `fraktor_actor_execution_host`, but it conflicts with a previous package which links to `fraktor_actor_execution_host` as well:
package `fraktor-actor v0.0.0`
Only one package in the dependency graph may specify the same links value.
"""
COMPILE_ERROR = f"""error[E0425]: cannot find value `x` in this scope
 --> src/lib.rs:3:5
  | #[export_name = "{SYMBOL}"]
"""


class ReadBuildTest(unittest.TestCase):
    def test_a_build_that_exits_zero_linked(self):
        self.assertEqual(link_common.read_build(0, "    Finished `dev` profile", SYMBOL), link_common.LINKED)

    def test_each_linker_names_a_missing_symbol(self):
        for output in (LLD_MISSING, BFD_MISSING, LD64_MISSING):
            with self.subTest(output=output.splitlines()[2]):
                self.assertEqual(link_common.read_build(1, output, SYMBOL), link_common.MISSING)

    def test_each_linker_names_a_duplicate_symbol(self):
        for output in (LLD_DUPLICATE, BFD_DUPLICATE, LD64_DUPLICATE):
            with self.subTest(output=output.splitlines()[1]):
                self.assertEqual(link_common.read_build(1, output, SYMBOL), link_common.DUPLICATE)

    def test_a_link_error_that_does_not_name_the_symbol_is_not_the_diagnostic(self):
        output = LLD_MISSING.replace(SYMBOL, "some_other_symbol")
        self.assertEqual(link_common.read_build(1, output, SYMBOL), link_common.LINK_FAILED)

    def test_cargo_names_the_links_value_two_packages_declare(self):
        self.assertEqual(link_common.read_build(101, LINKS_CONFLICT, SYMBOL), link_common.LINKS_CONFLICT)

    def test_a_links_conflict_over_another_value_is_not_the_diagnostic(self):
        output = LINKS_CONFLICT.replace("fraktor_actor_execution_host", "z")
        self.assertEqual(link_common.read_build(101, output, SYMBOL), link_common.BUILD_FAILED)

    def test_a_compile_error_that_quotes_the_symbol_is_not_a_link_error(self):
        self.assertEqual(link_common.read_build(101, COMPILE_ERROR, SYMBOL), link_common.BUILD_FAILED)


class ReadObservationsTest(unittest.TestCase):
    def test_reads_the_lines_of_each_label(self):
        lines = "own.caught_panic=true\nown.reentry=Reused\nown.contexts=distinct\n"
        self.assertEqual(
            link_common.read_observations(lines),
            {"own": {"caught_panic": "true", "reentry": "Reused", "contexts": "distinct"}},
        )

    def test_a_host_is_named_by_what_it_did(self):
        self.assertEqual(check.host_of({"caught_panic": "true", "reentry": "Reused", "contexts": "distinct"}), "std")
        self.assertEqual(check.host_of({"caught_panic": "false", "reentry": "Refused", "contexts": "unnamed"}), "noop")
        self.assertEqual(
            check.host_of({"caught_panic": "false", "reentry": "Reused", "contexts": "same"}), "own_host.rs"
        )
        self.assertIsNone(check.host_of({"caught_panic": "true", "reentry": "Refused", "contexts": "unnamed"}))


class OtherTargetTest(unittest.TestCase):
    """The link-only pass for another target of the same system (#1974)."""

    def test_a_row_that_ran_or_ran_wrongly_linked_and_a_link_error_did_not(self):
        for observed in ("std", "noop", "exit 101", "2 definitions", "unknown {}"):
            self.assertEqual(check.link_outcome(observed), link_common.LINKED, observed)
        for observed in (
            link_common.MISSING,
            link_common.DUPLICATE,
            link_common.LINKS_CONFLICT,
            link_common.LINK_FAILED,
            link_common.BUILD_FAILED,
        ):
            self.assertEqual(check.link_outcome(observed), observed)
        # Cursor Bugbot on #1999: a link error with a detail after its kind did not link.
        also = f"{link_common.LINK_FAILED}: also names __fraktor_actor_port_deadline_timer_v0_2_0"
        self.assertEqual(check.link_outcome(also), also)

    def test_a_link_failure_with_a_detail_on_one_target_and_a_link_on_the_other_differ(self):
        # Cursor Bugbot on #1999: the own link failed naming a present symbol, the other linked.
        failed = f"{link_common.LINK_FAILED}: also names __fraktor_actor_port_deadline_timer_v0_2_0"
        self.assertEqual(check.other_target_verdict(failed, link_common.LINKED), "unexpected")
        self.assertEqual(check.other_target_verdict(link_common.LINKED, failed), "unexpected")
        self.assertEqual(check.other_target_verdict(failed, failed), "ok")
        self.assertEqual(check.other_target_verdict("std", link_common.LINKED), "ok")
        self.assertEqual(check.other_target_verdict(link_common.MISSING, link_common.MISSING), "ok")
        self.assertEqual(check.other_target_verdict(link_common.MISSING, link_common.LINKED), "unexpected")

    def test_the_other_target_is_linked_only(self):
        scenario = link_common.Scenario("x", (), ("example1",), "std", kind="deadline")
        other = check.other_target(scenario, "aarch64-apple-darwin")
        self.assertEqual((other.target, other.kind, other.expect), ("aarch64-apple-darwin", "host", "std"))
        self.assertIn("--target", link_common.cargo_build(other, "debug"))

    def test_the_macos_row_links_aarch64_apple_darwin_too(self):
        workflow = (Path(__file__).resolve().parents[2] / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertIn("ALSO_LINK: ${{ runner.os == 'macOS' && 'aarch64-apple-darwin' || '' }}", workflow)
        self.assertIn('--also-link-target "$ALSO_LINK"', workflow)

    def test_the_duplicate_scenarios_of_999_are_linked_again(self):
        duplicates = [s for s in check.scenarios() if s.expect == link_common.DUPLICATE and not s.target]
        self.assertGreaterEqual(len(duplicates), 3)

    def test_the_two_bundles_input_lives_under_tests(self):
        scenario = next(s for s in check.single_definer_scenarios() if s.name == "single: two versions of the bundle")
        self.assertEqual(scenario.workspace, "tests/two-bundles")
        self.assertEqual(scenario.expect, link_common.LINKS_CONFLICT)
        self.assertTrue((link_common.HERE / scenario.workspace / "Cargo.toml").is_file())


class VerdictTest(unittest.TestCase):
    def test_a_recorded_row_never_fails(self):
        scenario = link_common.Scenario("dup", (), ("example1",), link_common.DUPLICATE, recorded_only=True)
        self.assertEqual(link_common.verdict(scenario, "noop"), "recorded")
        self.assertEqual(link_common.verdict(scenario, link_common.DUPLICATE), "recorded")

    def test_an_asserted_row_fails_on_any_other_outcome(self):
        scenario = link_common.Scenario("std", (), ("example1",), "std")
        self.assertEqual(link_common.verdict(scenario, "std"), "ok")
        self.assertEqual(link_common.verdict(scenario, "noop"), "unexpected")


class CountDefinitionsTest(unittest.TestCase):
    def test_counts_the_defined_symbol_with_or_without_the_leading_underscore(self):
        listing = f"0000000000012340 T {SYMBOL}\n0000000100003f00 T _{SYMBOL}\n                 U {SYMBOL}\n0000000000012345 t other\n"
        self.assertEqual(link_common.count_definitions(listing, SYMBOL), 2)


class SymbolTest(unittest.TestCase):
    def test_the_symbol_carries_the_version_of_the_port(self):
        self.assertEqual(
            link_common.symbol_for('[package]\nname = "fraktor-actor-port"\nversion = "1.2.3"\n'),
            "__fraktor_actor_port_execution_host_v1_2_3",
        )

    def test_the_deadline_symbol_carries_the_version_of_the_port(self):
        manifest = '[package]\nname = "fraktor-actor-port"\nversion = "0.1.0"\n'
        self.assertEqual(link_common.deadline_symbol_for(manifest), "__fraktor_actor_port_deadline_timer_v0_1_0")


DEADLINE = "__fraktor_actor_port_deadline_timer_v0_0_0"
MSVC_MISSING_DEADLINE = f"""error: linking with `link.exe` failed: exit code: 1120
  = note: deadline_kernel.rlib(k.o) : error LNK2019: unresolved external symbol {DEADLINE} referenced in function _ZN15deadline_kernel5start17h0E
          ask.exe : fatal error LNK1120: 1 unresolved externals
"""
MSVC_DUPLICATE = f"""error: linking with `link.exe` failed: exit code: 1169
  = note: b.rlib(b.o) : error LNK2005: {SYMBOL} already defined in a.rlib(a.o)
          ask.exe : fatal error LNK1169: one or more multiply defined symbols found
"""
LD64_MISSING_DEADLINE = f"""error: linking with `cc` failed: exit status: 1
  = note: Undefined symbols for architecture arm64:
            "_{DEADLINE}", referenced from:
          ld: symbol(s) not found for architecture arm64
"""
MISMATCH_STDERR = """
thread 'main' panicked at port/src/deadline.rs:91:3:
the execution host and the deadline timer come from different invocations of `define_execution_host!`: more than one crate of the binary defines the execution host
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
"""


class DeadlineTest(unittest.TestCase):
    def test_a_missing_deadline_symbol_counts_only_when_the_scenario_names_it(self):
        self.assertEqual(link_common.read_build(1, LD64_MISSING_DEADLINE, (DEADLINE,)), link_common.MISSING)
        self.assertEqual(link_common.read_build(1, LD64_MISSING_DEADLINE, (SYMBOL,)), link_common.LINK_FAILED)

    def test_a_missing_symbol_fails_when_a_symbol_that_must_be_present_is_missing_too(self):
        both = LD64_MISSING_DEADLINE + f'            "_{SYMBOL}", referenced from:\n'
        self.assertEqual(link_common.read_build(1, LD64_MISSING_DEADLINE, (DEADLINE,), (SYMBOL,)), link_common.MISSING)
        self.assertNotEqual(link_common.read_build(1, both, (DEADLINE,), (SYMBOL,)), link_common.MISSING)

    def test_the_real_kernel_rows_expect_the_deadline_symbol_alone_missing_and_the_pair_running(self):
        rows = {s.name: s for s in deadline_rows.deadline_scenarios() if s.workspace == "real-kernel"}
        missing = rows["real kernel: blocking-api, host only, no ask"]
        self.assertEqual((missing.expect, missing.recorded_only, missing.features), (link_common.MISSING, False, ()))
        self.assertTrue(all("deadline_timer_v" in symbol for symbol in missing.symbols))
        self.assertTrue(all("execution_host_v" in symbol for symbol in missing.present))
        linked = rows["real kernel: blocking-api, host with deadlines, no ask"]
        self.assertEqual(
            (linked.expect, linked.features), (deadline_rows.selected(deadline_rows.WITH_DEADLINES), ("deadlines",))
        )

    def test_msvc_names_a_missing_and_a_duplicate_symbol(self):
        self.assertEqual(link_common.read_build(1, MSVC_MISSING_DEADLINE, (DEADLINE,)), link_common.MISSING)
        self.assertEqual(link_common.read_build(1, MSVC_DUPLICATE, (SYMBOL,)), link_common.DUPLICATE)

    def test_the_deadline_rows_cover_the_mechanisms_and_the_probe(self):
        names = [scenario.name for scenario in deadline_rows.deadline_scenarios()]
        self.assertTrue(any("marker probe" in name for name in names))
        for mechanism in ("no reference at the start", "#[used] static", "black_box"):
            with self.subTest(mechanism=mechanism):
                self.assertTrue(any(name.startswith("deadline (a)") and mechanism in name for name in names))
        chosen = next(
            s
            for s in deadline_rows.deadline_scenarios()
            if s.name == "deadline (a): control (iii) blocking-api on, ask never called"
        )
        self.assertEqual((chosen.expect, chosen.recorded_only), (link_common.MISSING, False))

    def test_the_marker_probe_reads_the_markers_and_the_control(self):
        self.assertEqual(
            deadline_rows.probe_outcome("probe.markers=distinct\nprobe.functions=folded\nprobe.twins=7\n"),
            "markers distinct, functions folded",
        )
        self.assertIsNone(deadline_rows.probe_outcome("probe.markers=distinct\n"))

    def test_the_host_selected_and_the_deadline_that_fired(self):
        stdout = "ask.host=with_deadlines\nask.deadline=fired\n"
        self.assertEqual(deadline_rows.deadline_outcome(0, stdout, ""), deadline_rows.B_SELECTED_OK)

    def test_the_marker_panic_is_read_from_the_exit_and_the_message(self):
        self.assertEqual(
            deadline_rows.deadline_outcome(101, "ask.host=host_only\n", MISMATCH_STDERR), deadline_rows.A_SELECTED_PANIC
        )

    def test_another_panic_is_not_the_marker_panic(self):
        self.assertEqual(
            deadline_rows.deadline_outcome(101, "ask.host=host_only\n", "panicked at other"),
            "host_only selected, exit 101",
        )

    def test_host_a_selected_without_the_panic_is_a_silent_mix(self):
        stdout = "ask.host=host_only\nask.deadline=fired\n"
        outcome = deadline_rows.deadline_outcome(0, stdout, "")
        self.assertEqual(outcome, "host_only selected, deadline fired")
        scenario = link_common.Scenario(
            "ii",
            (),
            ("ask",),
            deadline_rows.B_SELECTED_OK,
            allowed=(deadline_rows.A_SELECTED_PANIC, link_common.DUPLICATE),
        )
        self.assertEqual(link_common.verdict(scenario, outcome), "unexpected")

    def test_control_ii_accepts_each_of_its_three_outcomes(self):
        scenario = link_common.Scenario(
            "ii",
            (),
            ("ask",),
            deadline_rows.B_SELECTED_OK,
            allowed=(deadline_rows.A_SELECTED_PANIC, link_common.DUPLICATE),
        )
        for outcome in (deadline_rows.B_SELECTED_OK, deadline_rows.A_SELECTED_PANIC, link_common.DUPLICATE):
            with self.subTest(outcome=outcome):
                self.assertEqual(link_common.verdict(scenario, outcome), "ok")

    def test_a_binary_that_never_asks_names_its_host_alone(self):
        self.assertEqual(deadline_rows.deadline_outcome(0, "ask.host=old\n", ""), "old selected")

    def test_the_rlibs_of_the_inspected_packages_by_name_and_version(self):
        messages = "\n".join(
            [
                '{"reason":"compiler-artifact","package_id":"path+file:///x/port-v0-1-0#fraktor-actor-port@0.1.0",'
                '"target":{"name":"fraktor_actor_port"},"filenames":["/b/libfraktor_actor_port-1.rlib","/b/libfraktor_actor_port-1.rmeta"]}',
                '{"reason":"compiler-artifact","package_id":"path+file:///x/kernel#deadline-kernel@0.0.0",'
                '"target":{"name":"deadline_kernel"},"filenames":["/b/libdeadline_kernel-2.rlib"]}',
                '{"reason":"compiler-artifact","package_id":"path+file:///x/user#0.0.0",'
                '"target":{"name":"ask"},"filenames":["/b/ask"]}',
                '{"reason":"build-finished","success":true}',
            ]
        )
        self.assertEqual(
            object_inspection.rlibs_of(messages),
            {
                "fraktor-actor-port 0.1.0": "/b/libfraktor_actor_port-1.rlib",
                "deadline-kernel 0.0.0": "/b/libdeadline_kernel-2.rlib",
            },
        )

    def test_an_undefined_reference_and_the_objects_of_an_archive(self):
        macos = (
            f"/b/k.rlib(k-cgu.0.o):                  U _{DEADLINE}\n"
            "/b/k.rlib(k-cgu.0.o): 0000000000000010 T __ZN15deadline_kernel17execution_context17h0E\n"
        )
        gnu = f"/b/k.rlib:k-cgu.1.o:                  U {DEADLINE}\n/b/k.rlib:k-cgu.1.o:0000000000000010 T {SYMBOL}\n"
        self.assertTrue(object_inspection.undefined_in(f"                 U _{DEADLINE}\n", DEADLINE))
        self.assertFalse(object_inspection.undefined_in(f"                 U _{SYMBOL}\n", DEADLINE))
        self.assertEqual(object_inspection.object_referring(macos, DEADLINE), "k-cgu.0.o")
        self.assertEqual(
            object_inspection.symbols_named(macos, "execution_context"),
            ["__ZN15deadline_kernel17execution_context17h0E"],
        )
        self.assertEqual(
            object_inspection.object_defining(macos, "__ZN15deadline_kernel17execution_context17h0E"), "k-cgu.0.o"
        )
        self.assertEqual(object_inspection.object_referring(gnu, DEADLINE), "k-cgu.1.o")
        self.assertEqual(object_inspection.object_defining(gnu, SYMBOL), "k-cgu.1.o")

    def test_every_deadline_control_runs_under_option_a(self):
        names = [scenario.name for scenario in deadline_rows.deadline_scenarios()]
        for option in ("a",):
            for control in ("control (i)", "control (ii)", "control (iii)", "old host", "port version mismatch"):
                with self.subTest(option=option, control=control):
                    self.assertTrue(any(name.startswith(f"deadline ({option})") and control in name for name in names))


if __name__ == "__main__":
    unittest.main()
