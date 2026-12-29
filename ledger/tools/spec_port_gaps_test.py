#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""spec_port_gaps.py の試験（issue #1263）。原典・台帳・crates は一時ディレクトリに作る。"""

import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import spec_port_gaps as gaps  # noqa: E402
import spec_port_rust_text as rust_text  # noqa: E402

PEKKO_ACTOR = "actor-tests/src/test/scala/org/apache/pekko"
DISPATCHERS = f"{PEKKO_ACTOR}/actor/dispatch/DispatchersSpec.scala"
ROUTING = f"{PEKKO_ACTOR}/routing/ConfiguredLocalRoutingSpec.scala"
LOGGING = f"{PEKKO_ACTOR}/event/LoggingReceiveSpec.scala"
PROVIDER = f"{PEKKO_ACTOR}/actor/LocalActorRefProviderSpec.scala"
TYPED_WATCH = "actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala"
BYTES = f"{PEKKO_ACTOR}/util/DurationSpec.scala"


def node(node_id, status, approx=0, total=None, ported=None, excluded=()):
    module = node_id.split("/", 1)[0]
    return {
        "id": node_id,
        "status": status,
        "pekko": {"module": module, "class": Path(node_id).stem, "test_cases_approx": approx},
        "cases": {"total": total, "ported": ported, "passing": ported, "excluded": list(excluded)},
        "rust": {"test_file": None if status == "unported" else f"crates/fraktor-actor/tests/{Path(node_id).stem}.rs"},
    }


APPROVED = {"name": "x", "reason": "r", "approved_by": "owner", "approved_at": "2026-12-01"}
NODES = [
    node(DISPATCHERS, "unported", approx=22),
    node(ROUTING, "red", total=9, ported=3),
    node(LOGGING, "red", total=9, ported=1),
    node(PROVIDER, "unported", approx=8),
    node(TYPED_WATCH, "unported", approx=12),
    node(BYTES, "green", total=3, ported=2, excluded=[APPROVED]),
    node("stream-tests/src/test/scala/org/apache/pekko/stream/FlowSpec.scala", "unported", approx=5),
]


def write(root: Path, rel: str, text: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


class Fixture:
    def __init__(self, with_dispatchers=True, two_level=False):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.root = root
        self.crates = root / "crates"
        self.pekko = root / "pekko"
        kernel_dir = "crates/actor/kernel" if two_level else "crates/fraktor-actor-kernel"
        testkit_dir = "crates/actor-testkit/bundle" if two_level else "crates/fraktor-testkit"
        write(root, "Cargo.toml", f'[workspace]\nmembers = ["{kernel_dir}", "{testkit_dir}"]\nresolver = "2"\n')
        write(root, f"{kernel_dir}/Cargo.toml", '[package]\nname = "fraktor-actor-kernel"\nversion = "0.1.0"\nedition = "2021"\n')
        write(root, f"{kernel_dir}/src/lib.rs", "")
        write(root, f"{testkit_dir}/Cargo.toml", '[package]\nname = "fraktor-testkit"\nversion = "0.1.0"\nedition = "2021"\n')
        write(root, f"{testkit_dir}/src/lib.rs", "")
        write(
            self.pekko,
            "actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala",
            "private[pekko] class LocalActorRefProvider\n  final case class Nested()\n",
        )
        write(
            root,
            f"{kernel_dir}/src/kernel/provider.rs",
            "/// `ActorRefProvider.scala:691`\npub struct Provider;\n",
        )
        write(root, f"{testkit_dir}/src/coroner/watch_handle.rs", "pub struct WatchHandle;\n")
        write(root, f"{kernel_dir}/src/kernel/dispatch/dispatchers_test.rs", "struct DispatchersProbe;\n")
        if with_dispatchers:
            write(root, f"{kernel_dir}/src/kernel/dispatch/dispatchers.rs", "pub struct Dispatchers;\n")

    def rows(self):
        impl = gaps.index_implementation(self.crates, self.pekko)
        return gaps.build_rows(NODES, impl)

    def close(self):
        self.tmp.cleanup()


class SpecPortGapsTest(unittest.TestCase):
    def found(self, with_dispatchers=True):
        fixture = Fixture(with_dispatchers)
        self.addCleanup(fixture.close)
        rows = fixture.rows()
        return rows, {r.node_id: r for r in gaps.gaps(rows)}

    def test_unported_node_with_an_implemented_subject_is_a_gap(self):
        _, found = self.found()
        row = found[DISPATCHERS]
        self.assertEqual((row.priority, row.gap, row.approx), (gaps.HIGH, 22, True))
        self.assertEqual(row.evidence.path, "crates/fraktor-actor-kernel/src/kernel/dispatch/dispatchers.rs")

    def test_red_node_gap_is_total_minus_ported(self):
        _, found = self.found()
        self.assertEqual(found[ROUTING].gap, 6)
        self.assertEqual(found[LOGGING].gap, 8)

    def test_approved_exclusion_closes_the_gap(self):
        rows, found = self.found()
        self.assertNotIn(BYTES, found)
        self.assertIn(BYTES, {r.node_id for r in rows})

    def test_subject_defined_in_a_cited_original_file_counts_as_implemented(self):
        _, found = self.found()
        self.assertEqual(found[PROVIDER].evidence.name, "ActorRefProvider.scala")

    def test_evidence_comes_only_from_the_crates_of_the_module(self):
        rows, found = self.found()
        self.assertNotIn(TYPED_WATCH, found)
        self.assertIsNone({r.node_id: r for r in rows}[TYPED_WATCH].evidence)

    def test_modules_without_a_crate_are_not_listed(self):
        rows, _ = self.found()
        self.assertNotIn("stream-tests", {r.module for r in rows})

    def test_known_misses_are_listed(self):
        rows, _ = self.found()
        self.assertEqual(gaps.known_miss_errors(rows), [])

    def test_a_known_miss_that_is_fully_ported_is_not_an_error(self):
        rows, _ = self.found()
        ported = [
            replace(r, status="green", approx=False, total=9, ported=9) if r.node_id == LOGGING else r for r in rows
        ]
        self.assertNotIn(LOGGING, {r.node_id for r in gaps.gaps(ported)})
        self.assertEqual(gaps.known_miss_errors(ported), [])
        self.assertIn("移植済み（不足 0）", gaps.render(ported, "v2.0.0"))

    def test_unported_node_with_evidence_is_listed_even_with_zero_approx_cases(self):
        rows, _ = self.found()
        zero = [replace(r, total=0) if r.node_id == DISPATCHERS else r for r in rows]
        self.assertIn(DISPATCHERS, {r.node_id for r in gaps.gaps(zero)})

    def test_negative_control_missing_implementation_drops_the_known_miss(self):
        rows, found = self.found(with_dispatchers=False)
        self.assertNotIn(DISPATCHERS, found)
        errors = gaps.known_miss_errors(rows)
        self.assertEqual(len(errors), 1)
        self.assertTrue(errors[0].startswith("#1167"))
        self.assertIn("DispatchersSpec.scala", gaps.render(rows, "v2.0.0").split("## 実装の根拠が見つからない")[1])

    def test_red_node_without_a_counted_total_falls_back_to_the_approximate_count(self):
        fixture = Fixture()
        self.addCleanup(fixture.close)
        impl = gaps.index_implementation(fixture.crates, fixture.pekko)
        started = node(ROUTING, "red", approx=9, total=None, ported=None)
        row = gaps.build_rows([started], impl)[0]
        self.assertEqual((row.gap, row.approx), (9, True))
        self.assertIn(ROUTING, {r.node_id for r in gaps.gaps([row])})

    def test_test_only_code_in_production_files_is_not_evidence(self):
        text = (
            "pub struct Real;\n#[cfg(test)]\n#[derive(Debug)]\npub struct DispatchersFake;\n"
            "#[cfg(test)]\nmod tests {\n  struct DispatchersInline;\n}\n"
        )
        kept = gaps.production_text(text)
        self.assertIn("Real", kept)
        self.assertNotIn("DispatchersFake", kept)
        self.assertNotIn("DispatchersInline", kept)

    def test_production_code_after_an_inline_test_module_is_kept(self):
        text = '#[cfg(test)]\nmod tests {\n  fn f() { let _ = "}"; }\n}\npub struct Dispatchers;\n'
        kept = gaps.production_text(text)
        self.assertIn("pub struct Dispatchers;", kept)
        self.assertNotIn("fn f()", kept)

    def test_braces_in_comments_and_strings_do_not_end_a_test_module(self):
        text = (
            '#[cfg(test)]\nmod tests {\n    // }\n    /* } */\n    const S: &str = r#"}"#;\n'
            "    const C: char = '}';\n    struct DispatchersProbe;\n}\npub struct Real;\n"
        )
        kept = gaps.production_text(text)
        self.assertNotIn("DispatchersProbe", kept)
        self.assertIn("pub struct Real;", kept)

    def test_the_body_of_a_test_only_item_is_removed(self):
        text = "#[cfg(test)]\ntrait TestOnly { type DispatchersProbe; }\npub struct Real;\n"
        kept = gaps.production_text(text)
        self.assertNotIn("DispatchersProbe", kept)
        self.assertIn("pub struct Real;", kept)

    def test_semicolons_inside_brackets_do_not_end_a_test_only_item(self):
        text = "#[cfg(test)]\nfn helper() -> [u8; 1] {\n    struct DispatchersProbe;\n    [0]\n}\npub struct Real;\n"
        kept = gaps.production_text(text)
        self.assertNotIn("DispatchersProbe", kept)
        self.assertIn("pub struct Real;", kept)

    def test_test_only_fields_and_variants_keep_the_rest_of_the_file(self):
        text = (
            "pub struct Provider {\n    #[cfg(test)]\n    probe: (),\n    kept: u8,\n}\n"
            "pub enum Kind {\n    A,\n    #[cfg(test)]\n    DispatchersProbe\n}\n"
            "/// ActorRefProvider.scala:691\nimpl Provider {}\n"
        )
        kept = gaps.production_text(text)
        self.assertNotIn("probe", kept)
        self.assertNotIn("DispatchersProbe", kept)
        self.assertIn("kept: u8", kept)
        self.assertIn("ActorRefProvider.scala:691", kept)
        self.assertIn("impl Provider {}", kept)

    def test_test_only_configurations_are_removed_and_any_is_kept(self):
        self.assertIsNone(gaps.production_text("#![cfg(test)]\npub struct DispatchersProbe;\n"))
        text = (
            '#[cfg(all(test, feature = "std"))]\nstruct DispatchersProbe;\n'
            '#[cfg(any(test, feature = "std"))]\npub struct Shared;\n// #[cfg(test)]\npub struct Real;\n'
        )
        kept = gaps.production_text(text)
        self.assertNotIn("DispatchersProbe", kept)
        self.assertIn("pub struct Shared;", kept)
        self.assertIn("pub struct Real;", kept)

    def test_cfg_conditions_are_evaluated_with_test_false(self):
        for condition in (
            "test",
            " test ",
            "all(unix, all(test, unix))",
            'all(test, not(feature = "x"))',
            "not(not(test))",
        ):
            self.assertTrue(rust_text.is_test_only(condition), condition)
        for condition in ("any(test, unix)", "not(test)", "unix", 'feature = "std"', "all()"):
            self.assertFalse(rust_text.is_test_only(condition), condition)

    def test_generic_commas_do_not_end_a_test_only_item(self):
        text = "#[cfg(test)]\nfn helper<T, U>() { struct DispatchersProbe; }\npub struct Real;\n"
        kept = gaps.production_text(text)
        self.assertNotIn("DispatchersProbe", kept)
        self.assertIn("pub struct Real;", kept)

    def test_an_inner_attribute_in_a_module_removes_only_that_module(self):
        text = "mod tests {\n    #![cfg(test)]\n    struct DispatchersProbe;\n}\npub struct Dispatchers;\n"
        kept = gaps.production_text(text)
        self.assertNotIn("DispatchersProbe", kept)
        self.assertIn("pub struct Dispatchers;", kept)

    def test_doc_comments_of_a_test_only_item_are_removed_with_it(self):
        text = "/// Dispatchers.scala\n#[cfg(test)]\nstruct Probe;\n/// Real.scala\npub struct Real;\n"
        kept = gaps.production_text(text)
        self.assertNotIn("Dispatchers.scala", kept)
        self.assertIn("/// Real.scala", kept)

    def test_strings_are_neither_citations_nor_declarations(self):
        fixture = Fixture(with_dispatchers=False)
        self.addCleanup(fixture.close)
        write(
            fixture.crates,
            "fraktor-actor-kernel/src/lib.rs",
            'const A: &str = "Dispatchers.scala";\nconst B: &str = "struct DispatchersProbe;";\n',
        )
        write(
            fixture.crates, "fraktor-actor-kernel/src/kernel/dispatchers.rs", "#![cfg(test)]\npub struct Dispatchers;\n"
        )
        rows = fixture.rows()
        self.assertIsNone({r.node_id: r for r in rows}[DISPATCHERS].evidence)

    def test_unported_node_uses_recorded_counts_when_present(self):
        fixture = Fixture()
        self.addCleanup(fixture.close)
        impl = gaps.index_implementation(fixture.crates, fixture.pekko)
        recorded = node(DISPATCHERS, "unported", approx=18, total=20, ported=1)
        row = gaps.build_rows([recorded], impl)[0]
        self.assertEqual((row.total, row.approx, row.ported, row.gap), (20, False, 1, 19))

    def test_test_only_macros_at_file_scope_keep_the_rest_of_the_file(self):
        for item in (
            "macro_rules! m { () => {} }",
            "helper! { struct DispatchersProbe; }",
            "helper!(DispatchersProbe);",
        ):
            kept = gaps.production_text(f"#[cfg(test)]\n{item}\npub struct Real;\n")
            self.assertNotIn(item, kept)
            self.assertIn("pub struct Real;", kept)

    def test_acronyms_match_their_camel_case_spelling(self):
        impl = gaps.Implementation(
            ((1, "TestFsmRef", "fraktor-testkit", "a.rs"), (2, "test_fsm_ref_value", "fraktor-testkit", "b.rs")), {}
        )
        self.assertEqual(impl.find("TestFSMRef", ("fraktor-testkit",), "testkit").name, "TestFsmRef")
        files_only = gaps.Implementation(((2, "test_fsm_ref_value", "fraktor-testkit", "b.rs"),), {})
        self.assertEqual(files_only.find("TestFSMRef", ("fraktor-testkit",), "testkit").name, "test_fsm_ref_value.rs")
        self.assertIsNone(impl.find("TestFSMRefX", ("fraktor-testkit",), "testkit"))

    def test_versioned_source_directories_render_apart(self):
        rows = [
            gaps.Row(
                f"actor-tests/src/test/{d}/org/apache/pekko/util/LineNumberSpec.scala",
                "actor-tests",
                "LineNumberSpec",
                "unported",
                7,
                True,
                0,
                0,
                None,
            )
            for d in ("scala-2", "scala-3")
        ]
        self.assertEqual(len({gaps._short(r) for r in rows}), 2)

    def test_test_sources_are_not_evidence(self):
        rows, _ = self.found(with_dispatchers=False)
        self.assertIsNone({r.node_id: r for r in rows}[DISPATCHERS].evidence)

    def test_render_is_stable_and_check_reports_the_difference(self):
        rows, _ = self.found()
        text = gaps.render(rows, "v2.0.0")
        self.assertEqual(text, gaps.render(list(reversed(rows)), "v2.0.0"))
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "gaps.md"
            out.write_text(text, encoding="utf-8")
            self.assertEqual(gaps.report_diff(out, text), 0)
            self.assertEqual(gaps.report_diff(out, text + "x\n"), 1)

    def test_two_level_layout_matches_flat_evidence_and_fails_on_hidden_crate(self):
        flat = Fixture(two_level=False)
        two = Fixture(two_level=True)
        self.addCleanup(flat.close)
        self.addCleanup(two.close)
        flat_found = {r.node_id: r for r in gaps.gaps(flat.rows())}
        two_found = {r.node_id: r for r in gaps.gaps(two.rows())}
        self.assertEqual(set(flat_found), set(two_found))
        self.assertEqual(two_found[DISPATCHERS].evidence.path, "crates/actor/kernel/src/kernel/dispatch/dispatchers.rs")

        # Hide an unregistered crate under crates/.
        write(two.root, "crates/stream/kernel/Cargo.toml", '[package]\nname = "fraktor-stream-kernel"\nversion = "0.1.0"\nedition = "2021"\n')
        write(two.root, "crates/stream/kernel/src/lib.rs", "pub struct Hidden;\n")
        with self.assertRaisesRegex(RuntimeError, "crates/stream/kernel/Cargo.toml"):
            gaps.index_implementation(two.crates, two.pekko)

    def test_crate_without_src_directory_fails_and_names_the_crate(self):
        fixture = Fixture(two_level=True)
        self.addCleanup(fixture.close)
        write(
            fixture.root,
            "Cargo.toml",
            '[workspace]\nmembers = ["crates/actor/kernel", "crates/actor-testkit/bundle", "crates/actor/no-src"]\nresolver = "2"\n',
        )
        write(
            fixture.root,
            "crates/actor/no-src/Cargo.toml",
            '[package]\nname = "fraktor-actor-no-src"\nversion = "0.1.0"\nedition = "2021"\n\n'
            '[[bin]]\nname = "no_src"\npath = "main.rs"\n',
        )
        write(fixture.root, "crates/actor/no-src/main.rs", "fn main() {}\n")
        with self.assertRaisesRegex(RuntimeError, "fraktor-actor-no-src"):
            gaps.index_implementation(fixture.crates, fixture.pekko)


if __name__ == "__main__":
    unittest.main()
