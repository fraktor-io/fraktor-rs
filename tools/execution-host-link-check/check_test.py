# SPDX-License-Identifier: Apache-2.0
"""Tests of check.py's reading of cargo's output and of the binaries' lines."""

import unittest
from pathlib import Path

import check
import link_common

SYMBOL = "__fraktor_actor_port_execution_host_abi_v3"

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
        also = f"{link_common.LINK_FAILED}: also names something"
        self.assertEqual(check.link_outcome(also), also)

    def test_a_link_failure_with_a_detail_on_one_target_and_a_link_on_the_other_differ(self):
        # Cursor Bugbot on #1999: the own link failed naming a present symbol, the other linked.
        failed = f"{link_common.LINK_FAILED}: also names something"
        self.assertEqual(check.other_target_verdict(failed, link_common.LINKED), "unexpected")
        self.assertEqual(check.other_target_verdict(link_common.LINKED, failed), "unexpected")
        self.assertEqual(check.other_target_verdict(failed, failed), "ok")
        self.assertEqual(check.other_target_verdict("std", link_common.LINKED), "ok")
        self.assertEqual(check.other_target_verdict(link_common.MISSING, link_common.MISSING), "ok")
        self.assertEqual(check.other_target_verdict(link_common.MISSING, link_common.LINKED), "unexpected")

    def test_the_other_target_is_linked_only(self):
        scenario = link_common.Scenario("x", (), ("example1",), "std", kind="start")
        other = check.other_target(scenario, "aarch64-apple-darwin")
        self.assertEqual((other.target, other.kind, other.expect), ("aarch64-apple-darwin", "host", "std"))
        self.assertIn("--target", link_common.cargo_build(other, "debug"))

    def test_the_macos_row_links_aarch64_apple_darwin_too(self):
        workflow = (Path(__file__).resolve().parents[2] / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertIn("ALSO_LINK: aarch64-apple-darwin", workflow)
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
    PREFIX = "__fraktor_actor_port_execution_host_"

    def source(self, declared: str, defined: str) -> str:
        return f'  #[link_name = "{self.PREFIX}{declared}"]\n      #[export_name = "{self.PREFIX}{defined}"]\n'

    def test_the_symbol_carries_the_abi_tag_of_the_port(self):
        for tag in ("abi_v3", "abi_v3_stack_trace", "abi_v12_life"):
            with self.subTest(tag=tag):
                self.assertEqual(link_common.symbol_for(self.source(tag, tag)), self.PREFIX + tag)

    def test_a_name_that_follows_the_crate_version_is_rejected(self):
        for tag in ("v0_0_0", "v0_1_0", "v0_2_0", "v0_2_0_stack_trace", "abi_v0_2_0", "abi_v"):
            with self.subTest(tag=tag), self.assertRaisesRegex(SystemExit, f"{tag} carries no ABI tag"):
                link_common.symbol_for(self.source(tag, tag))

    def test_a_definition_under_another_abi_tag_is_rejected(self):
        for defined in ("abi_v4_stack_trace", "v0_2_0_stack_trace"):
            with (
                self.subTest(defined=defined),
                self.assertRaisesRegex(SystemExit, f"declares .*abi_v3_stack_trace and defines .*_{defined}"),
            ):
                link_common.symbol_for(self.source("abi_v3_stack_trace", defined))

    def test_a_source_without_the_definition_is_rejected(self):
        declaration = self.source("abi_v3", "abi_v3").splitlines()[0]
        with self.assertRaisesRegex(SystemExit, "0 names by export_name"):
            link_common.symbol_for(declaration)

    def test_the_real_port_declares_its_symbol(self):
        symbol = link_common.symbol_for(link_common.PORT_SOURCE.read_text())
        self.assertIn(f'#[export_name = "{symbol}"]', link_common.PORT_SOURCE.read_text())

    def test_the_port_of_the_mismatch_defines_another_abi_tag(self):
        other = (link_common.HERE / "port-v0-99-0/src/lib.rs").read_text()
        name = f'#[export_name = "{self.PREFIX}abi_v99"]'
        self.assertIn(name, other)
        self.assertNotIn(name, link_common.PORT_SOURCE.read_text())


MSVC_MISSING = f"""error: linking with `link.exe` failed: exit code: 1120
  = note: kernel.rlib(k.o) : error LNK2019: unresolved external symbol {SYMBOL} referenced in function _ZN6kernel5start17h0E
          user.exe : fatal error LNK1120: 1 unresolved externals
"""
MSVC_DUPLICATE = f"""error: linking with `link.exe` failed: exit code: 1169
  = note: b.rlib(b.o) : error LNK2005: {SYMBOL} already defined in a.rlib(a.o)
          ask.exe : fatal error LNK1169: one or more multiply defined symbols found
"""


class MsvcTest(unittest.TestCase):
    def test_msvc_names_a_missing_and_a_duplicate_symbol(self):
        self.assertEqual(link_common.read_build(1, MSVC_MISSING, SYMBOL), link_common.MISSING)
        self.assertEqual(link_common.read_build(1, MSVC_DUPLICATE, SYMBOL), link_common.DUPLICATE)


class RealKernelTest(unittest.TestCase):
    def test_the_real_kernel_row_runs_the_start_binary_and_is_asserted(self):
        rows = [s for s in check.scenarios() if s.workspace == "real-kernel"]
        self.assertEqual([(s.bins, s.expect, s.recorded_only) for s in rows], [(("start",), check.STARTED, False)])

    def test_only_the_line_of_the_started_system_counts_as_started(self):
        scenario = check.real_kernel_scenario()
        started = link_common.read_observations("start.system=RealKernel\n")["start"]
        self.assertEqual(check.outcome_of(scenario, started), check.STARTED)
        self.assertIsNone(check.outcome_of(scenario, {"system": "Other"}))
        self.assertIsNone(check.outcome_of(scenario, check.HOSTS["std"]))


if __name__ == "__main__":
    unittest.main()
