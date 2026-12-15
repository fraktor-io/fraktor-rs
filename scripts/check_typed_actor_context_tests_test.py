#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/check_typed_actor_context_tests.py (#2039)."""

from __future__ import annotations

import io
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

import check_typed_actor_context_tests as checker  # noqa: E402

SAMPLE_ACTOR_CONTEXT = """\
// SPDX-License-Identifier: Apache-2.0
pub trait ActorContext<T: 'static> {
  fn self_ref(&self);
  fn spawn_child(&mut self);
}

impl<T: 'static> dyn ActorContext<T> + '_ {
  pub fn spawn(&mut self) {
    self.spawn_child();
  }
}
"""

SAMPLE_CARGO_TOML = """\
[package]
name = "fraktor-testkit-typed"
version = "0.0.0"
"""

SAMPLE_REAL_TEST = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn exercises_context() {
  let kit = ActorTestKit::new("Sample");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    let _ = ctx.spawn();
    Behaviors::same()
  }));
}
"""


HARNESS_CARGO_TOML = (
    '[package]\nname = "fraktor-testkit-typed"\nversion = "0.0.0"\nautotests = false\n\n'
    '[[test]]\nname = "integration"\npath = "tests/integration.rs"\n'
)

SPAWN_ONLY_IN_BODY_TEST = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn exercises_context() {
  let kit = ActorTestKit::new("Sample");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    BODY
    let _ = ctx.self_ref();
    Behaviors::same()
  }));
}
"""


class TypedActorContextTestsGateTest(unittest.TestCase):
    def make_workspace(
        self,
        actor_context: str = SAMPLE_ACTOR_CONTEXT,
        cargo_toml: str = SAMPLE_CARGO_TOML,
        tests: dict[str, str] | None = None,
    ) -> Path:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        actor_context_path = root / checker.ACTOR_CONTEXT_REL
        actor_context_path.parent.mkdir(parents=True, exist_ok=True)
        actor_context_path.write_text(actor_context, encoding="utf-8")

        cargo_path = root / checker.TESTKIT_CARGO_REL
        cargo_path.parent.mkdir(parents=True, exist_ok=True)
        cargo_path.write_text(cargo_toml, encoding="utf-8")

        for rel, body in (tests if tests is not None else {"real_system_test.rs": SAMPLE_REAL_TEST}).items():
            path = root / checker.TESTKIT_TESTS_REL / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body, encoding="utf-8")
        return root

    def run_cli(self, root: Path) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = checker.main(["--root", str(root)])
        return code, stdout.getvalue(), stderr.getvalue()

    def test_real_repository_passes(self) -> None:
        code, stdout, stderr = self.run_cli(REPO)
        self.assertEqual(code, 0, stderr)
        self.assertEqual(stderr, "")
        self.assertIn("0 missing", stdout)

    def test_sample_workspace_passes_with_delegated_erased_method(self) -> None:
        root = self.make_workspace()
        code, stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 0, stderr)
        self.assertIn("2/2 covered, 0 missing", stdout)

    def test_negative_control_adding_untested_trait_method_fails(self) -> None:
        modified = SAMPLE_ACTOR_CONTEXT.replace(
            "  fn spawn_child(&mut self);\n", "  fn spawn_child(&mut self);\n  fn untested_mouth(&mut self);\n"
        )
        root = self.make_workspace(actor_context=modified)
        code, stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::untested_mouth", stderr)
        self.assertIn(checker.SUGGESTED_TEST_FILE, stderr)
        self.assertIn("1 missing", stdout)

    def test_negative_control_adding_untested_dyn_method_fails(self) -> None:
        modified = SAMPLE_ACTOR_CONTEXT.replace(
            "  fn spawn_child(&mut self);\n", "  fn spawn_child(&mut self);\n  fn pipe_erased(&mut self);\n"
        ).replace(
            "  pub fn spawn(&mut self) {\n    self.spawn_child();\n  }\n",
            "  pub fn spawn(&mut self) {\n    self.spawn_child();\n  }\n"
            "  pub fn pipe_to_self(&mut self) {\n    self.pipe_erased();\n  }\n",
        )
        root = self.make_workspace(actor_context=modified)
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::pipe_to_self", stderr)
        self.assertNotIn("ActorContext::pipe_erased", stderr)

    def test_behavior_test_kit_only_file_does_not_count(self) -> None:
        stub_only = SAMPLE_REAL_TEST.replace("ActorTestKit", "BehaviorTestKit")
        root = self.make_workspace(tests={"real_system_test.rs": stub_only})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_mixed_file_ignores_behavior_test_kit_test_body(self) -> None:
        mixed = """\
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit};

#[test]
fn real_only_calls_self_ref() {
  let kit = ActorTestKit::new("Mixed");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    Behaviors::same()
  }));
}

#[test]
fn stub_calls_spawn() {
  let mut kit = BehaviorTestKit::new(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.spawn();
    Behaviors::same()
  }));
  kit.run(());
}
"""
        root = self.make_workspace(tests={"real_system_test.rs": mixed})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertNotIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_ignored_test_does_not_count(self) -> None:
        ignored = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn active_only_calls_self_ref() {
  let kit = ActorTestKit::new("Active");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    Behaviors::same()
  }));
}

#[test]
#[ignore = "not wired yet"]
fn ignored_calls_spawn() {
  let kit = ActorTestKit::new("Ignored");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.spawn();
    Behaviors::same()
  }));
}
"""
        root = self.make_workspace(tests={"real_system_test.rs": ignored})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertNotIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_comments_strings_and_testkit_receiver_do_not_count(self) -> None:
        tricky = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn only_kit_spawn_and_commented_self_ref() {
  let kit = ActorTestKit::new("Tricky");
  // ctx.self_ref();
  let _ = "ctx.spawn()";
  let _ = kit.spawn(Behaviors::ignore());
}
"""
        root = self.make_workspace(tests={"real_system_test.rs": tricky})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_unregistered_test_file_does_not_count(self) -> None:
        root = self.make_workspace(
            cargo_toml='[package]\nname = "fraktor-testkit-typed"\nversion = "0.0.0"\n',
            tests={"subdir/unregistered_test.rs": SAMPLE_REAL_TEST},
        )
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_autotests_false_ignores_unregistered_top_level_test(self) -> None:
        root = self.make_workspace(
            cargo_toml='[package]\nname = "fraktor-testkit-typed"\nversion = "0.0.0"\nautotests = false\n',
            tests={"real_system_test.rs": SAMPLE_REAL_TEST},
        )
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_autotests_false_discovers_modules_wired_in_registered_harness(self) -> None:
        cargo = (
            '[package]\nname = "fraktor-testkit-typed"\nversion = "0.0.0"\nautotests = false\n\n'
            '[[test]]\nname = "integration"\npath = "tests/integration.rs"\n'
        )
        root = self.make_workspace(
            cargo_toml=cargo,
            tests={
                "integration.rs": "mod real_system_test;\n",
                "real_system_test.rs": SAMPLE_REAL_TEST,
            },
        )
        code, stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 0, stderr)
        self.assertIn("2/2 covered, 0 missing", stdout)

    def test_autotests_false_ignores_unwired_sibling_with_registered_harness(self) -> None:
        cargo = (
            '[package]\nname = "fraktor-testkit-typed"\nversion = "0.0.0"\nautotests = false\n\n'
            '[[test]]\nname = "integration"\npath = "tests/integration.rs"\n'
        )
        root = self.make_workspace(
            cargo_toml=cargo,
            tests={
                "integration.rs": "// mod real_system_test;\n",
                "real_system_test.rs": SAMPLE_REAL_TEST,
            },
        )
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_helper_function_counts_only_when_reachable_from_active_actor_test_kit_test(self) -> None:
        with_helper = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn helper_behavior() {
  let _ = Behaviors::receive(|child_ctx, _: ()| {
    let _ = child_ctx.self_ref();
    let _ = child_ctx.spawn();
    Behaviors::same()
  });
}

#[test]
fn runs_helper() {
  let kit = ActorTestKit::new("Helper");
  helper_behavior();
  let _ = kit;
}
"""
        root = self.make_workspace(tests={"real_system_test.rs": with_helper})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 0, stderr)

        # Negative control: removing the helper call leaves the helper unused and must fail.
        without_call = with_helper.replace("  helper_behavior();\n", "")
        root_unused = self.make_workspace(tests={"real_system_test.rs": without_call})
        code_unused, _stdout_unused, stderr_unused = self.run_cli(root_unused)
        self.assertEqual(code_unused, 1)
        self.assertIn("ActorContext::self_ref", stderr_unused)
        self.assertIn("ActorContext::spawn", stderr_unused)

    def test_helper_passed_as_function_value_counts_only_when_referenced(self) -> None:
        with_fn_value = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn build_behavior(ctx: &mut dyn ActorContext<()>) -> Behavior<()> {
  let _ = ctx.self_ref();
  let _ = ctx.spawn();
  Behaviors::same()
}

#[test]
fn spawns_via_function_value() {
  let kit = ActorTestKit::new("FnValue");
  let _ = kit.spawn(Behaviors::setup(build_behavior));
}
"""
        root = self.make_workspace(tests={"real_system_test.rs": with_fn_value})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 0, stderr)

        # Negative control: test not referencing `build_behavior` must not count it.
        unreferenced = with_fn_value.replace("Behaviors::setup(build_behavior)", "Behaviors::ignore()")
        root_unref = self.make_workspace(tests={"real_system_test.rs": unreferenced})
        code_unref, _stdout_unref, stderr_unref = self.run_cli(root_unref)
        self.assertEqual(code_unref, 1)
        self.assertIn("ActorContext::self_ref", stderr_unref)
        self.assertIn("ActorContext::spawn", stderr_unref)

    def test_local_variable_with_same_name_as_unused_helper_does_not_count(self) -> None:
        local_var_same_name = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn build_behavior(ctx: &mut dyn ActorContext<()>) -> Behavior<()> {
  let _ = ctx.self_ref();
  let _ = ctx.spawn();
  Behaviors::same()
}

#[test]
fn binds_local_variable_with_same_name() {
  let kit = ActorTestKit::new("LocalVar");
  let build_behavior = 1;
  let _ = build_behavior;
  let _ = kit.spawn(Behaviors::ignore());
  let _ = Option::Some(build_behavior);
}
"""
        root = self.make_workspace(tests={"real_system_test.rs": local_var_same_name})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_mixed_file_counts_helper_called_by_actor_test_kit_and_excludes_stub_helper(self) -> None:
        mixed_helpers = """\
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit};

fn real_helper() {
  let kit = ActorTestKit::new("MixedHelper");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    Behaviors::same()
  }));
}

fn stub_helper() {
  let mut kit = BehaviorTestKit::new(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.spawn();
    Behaviors::same()
  }));
  kit.run(());
}

#[test]
fn real_test_calls_real_helper() {
  real_helper();
}

#[test]
fn stub_test_calls_stub_helper() {
  stub_helper();
}
"""
        root = self.make_workspace(tests={"real_system_test.rs": mixed_helpers})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertNotIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_nested_cfg_attr_same_line_and_multiline_ignore_do_not_count(self) -> None:
        cases = {
            "nested_cfg_attr_after_test": """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn active_self_ref() {
  let kit = ActorTestKit::new("Active");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    Behaviors::same()
  }));
}

#[test]
#[cfg_attr(not(feature = "foo"), ignore = "nested predicate")]
fn ignored_nested_after() {
  let kit = ActorTestKit::new("Ignored");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.spawn();
    Behaviors::same()
  }));
}
""",
            "same_line_ignore_before_test": """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn active_self_ref() {
  let kit = ActorTestKit::new("Active");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    Behaviors::same()
  }));
}

#[ignore = "same line"] #[test]
fn ignored_same_line() {
  let kit = ActorTestKit::new("Ignored");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.spawn();
    Behaviors::same()
  }));
}
""",
            "multiline_nested_cfg_attr_before_test": """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn active_self_ref() {
  let kit = ActorTestKit::new("Active");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    Behaviors::same()
  }));
}

#[cfg_attr(
  all(unix, not(miri)),
  ignore = "multiline nested"
)]
#[test]
fn ignored_multiline_before() {
  let kit = ActorTestKit::new("Ignored");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.spawn();
    Behaviors::same()
  }));
}
""",
        }
        for name, body in cases.items():
            with self.subTest(case=name):
                root = self.make_workspace(tests={"real_system_test.rs": body})
                code, _stdout, stderr = self.run_cli(root)
                self.assertEqual(code, 1)
                self.assertNotIn("ActorContext::self_ref", stderr)
                self.assertIn("ActorContext::spawn", stderr)

    def test_actor_test_kit_only_in_ignored_test_does_not_qualify_other_tests(self) -> None:
        only_in_ignored = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
#[ignore = "not ready"]
fn ignored_real_system_test() {
  let _kit = ActorTestKit::new("IgnoredOnly");
}

#[test]
fn non_actor_test_kit_test() {
  let _ = Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    let _ = ctx.spawn();
    Behaviors::same()
  });
}
"""
        root = self.make_workspace(tests={"real_system_test.rs": only_in_ignored})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_nested_inline_module_resolves_out_of_line_child(self) -> None:
        cargo = (
            '[package]\nname = "fraktor-testkit-typed"\nversion = "0.0.0"\nautotests = false\n\n'
            '[[test]]\nname = "integration"\npath = "tests/integration.rs"\n'
        )
        root = self.make_workspace(
            cargo_toml=cargo,
            tests={
                "integration.rs": "mod suite {\n  mod child;\n}\n",
                "suite/child.rs": SAMPLE_REAL_TEST,
            },
        )
        code, stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 0, stderr)
        self.assertIn("2/2 covered, 0 missing", stdout)

        # Multi-level nested inline modules also resolve relative to the full inline path.
        root_deep = self.make_workspace(
            cargo_toml=cargo,
            tests={
                "integration.rs": "mod outer {\n  pub mod inner {\n    mod leaf;\n  }\n}\n",
                "outer/inner/leaf.rs": SAMPLE_REAL_TEST,
            },
        )
        code_deep, stdout_deep, stderr_deep = self.run_cli(root_deep)
        self.assertEqual(code_deep, 0, stderr_deep)
        self.assertIn("2/2 covered, 0 missing", stdout_deep)

        # Negative control: a sibling file at tests/child.rs does not match `mod suite { mod child; }`.
        root_wrong_dir = self.make_workspace(
            cargo_toml=cargo,
            tests={
                "integration.rs": "mod suite {\n  mod child;\n}\n",
                "child.rs": SAMPLE_REAL_TEST,
            },
        )
        code_wrong, _stdout_wrong, stderr_wrong = self.run_cli(root_wrong_dir)
        self.assertEqual(code_wrong, 1)
        self.assertIn("ActorContext::self_ref", stderr_wrong)
        self.assertIn("ActorContext::spawn", stderr_wrong)

    def test_cfg_disabled_module_and_children_do_not_count(self) -> None:
        cargo = (
            '[package]\nname = "fraktor-testkit-typed"\nversion = "0.0.0"\nautotests = false\n\n'
            '[[test]]\nname = "integration"\npath = "tests/integration.rs"\n'
        )
        disabled_cases = {
            "out_of_line_cfg_any": {
                "integration.rs": "#[cfg(any())]\nmod real_system_test;\n",
                "real_system_test.rs": "mod child;\n",
                "real_system_test/child.rs": SAMPLE_REAL_TEST,
            },
            "out_of_line_cfg_any_with_other_attr": {
                "integration.rs": "#[allow(dead_code)]\n#[cfg( any ( ) )]\npub mod real_system_test;\n",
                "real_system_test.rs": SAMPLE_REAL_TEST,
            },
            "inline_cfg_any_wrapping_out_of_line_child": {
                "integration.rs": "#[cfg(any())]\nmod suite {\n  mod child;\n}\n",
                "suite/child.rs": SAMPLE_REAL_TEST,
            },
            "inline_cfg_any_with_inline_test": {
                "integration.rs": f"#[cfg(any())]\nmod disabled_inline {{\n{SAMPLE_REAL_TEST}}}\n",
            },
            "cfg_all_containing_any": {
                "integration.rs": "#[cfg(all(unix, any()))]\nmod real_system_test;\n",
                "real_system_test.rs": SAMPLE_REAL_TEST,
            },
        }
        for name, files in disabled_cases.items():
            with self.subTest(case=name):
                root = self.make_workspace(cargo_toml=cargo, tests=files)
                code, _stdout, stderr = self.run_cli(root)
                self.assertEqual(code, 1)
                self.assertIn("ActorContext::self_ref", stderr)
                self.assertIn("ActorContext::spawn", stderr)

        # Positive controls: non-disabled cfg attributes still include the module.
        for attr in ("#[cfg(test)]", "#[cfg(not(any()))]"):
            with self.subTest(enabled_attr=attr):
                root = self.make_workspace(
                    cargo_toml=cargo,
                    tests={
                        "integration.rs": f"{attr}\nmod real_system_test;\n",
                        "real_system_test.rs": SAMPLE_REAL_TEST,
                    },
                )
                code, stdout, stderr = self.run_cli(root)
                self.assertEqual(code, 0, stderr)
                self.assertIn("2/2 covered, 0 missing", stdout)

    def assert_files_cover(self, files: dict[str, str], covered: bool) -> str:
        root = self.make_workspace(cargo_toml=HARNESS_CARGO_TOML, tests=files)
        code, stdout, stderr = self.run_cli(root)
        if covered:
            self.assertEqual(code, 0, stderr)
            self.assertIn("2/2 covered, 0 missing", stdout)
        else:
            self.assertEqual(code, 1, stdout)
        return stderr

    def test_inner_cfg_disabled_module_and_descendants_do_not_count(self) -> None:
        cases = {
            "external_child_file": {
                "integration.rs": "mod suite {\n  mod child;\n}\n",
                "suite/child.rs": "#![cfg(any())]\n" + SAMPLE_REAL_TEST,
            },
            "external_child_descendant": {
                "integration.rs": "mod suite {\n  mod child;\n}\n",
                "suite/child.rs": "#![cfg(any())]\nmod grand;\n",
                "suite/child/grand.rs": SAMPLE_REAL_TEST,
            },
            "registered_root_file": {"integration.rs": "#![allow(unused)]\n#![cfg(any())]\n" + SAMPLE_REAL_TEST},
            "inline_body_with_out_of_line_child": {
                "integration.rs": "mod suite {\n  #![cfg(any())]\n  mod child;\n}\n",
                "suite/child.rs": SAMPLE_REAL_TEST,
            },
            "inline_body_with_inline_test": {
                "integration.rs": f"mod suite {{\n  #![cfg(any())]\n{SAMPLE_REAL_TEST}}}\n"
            },
        }
        for name, files in cases.items():
            with self.subTest(case=name):
                stderr = self.assert_files_cover(files, covered=False)
                self.assertIn("ActorContext::self_ref", stderr)
                self.assertIn("ActorContext::spawn", stderr)

        for attr in ("#![cfg(not(any()))]", "#![cfg(test)]", "#![allow(dead_code)]"):
            with self.subTest(enabled_inner_attr=attr):
                self.assert_files_cover(
                    {
                        "integration.rs": "mod suite {\n  mod child;\n}\n",
                        "suite/child.rs": f"{attr}\n{SAMPLE_REAL_TEST}",
                    },
                    covered=True,
                )
                self.assert_files_cover(
                    {"integration.rs": f"mod suite {{\n  {attr}\n{SAMPLE_REAL_TEST}}}\n"}, covered=True
                )

    def test_cfg_trailing_comma_evaluates_like_plain_predicate(self) -> None:
        test_fn = SAMPLE_REAL_TEST.replace("#[test]\n", "ATTR\n#[test]\n")
        for predicate in ("any(),", "all(unix, any(),)", "all(any(),),"):
            with self.subTest(module=predicate):
                self.assert_files_cover(
                    {
                        "integration.rs": f"#[cfg({predicate})]\nmod real_system_test;\n",
                        "real_system_test.rs": SAMPLE_REAL_TEST,
                    },
                    covered=False,
                )
                self.assert_files_cover(
                    {"integration.rs": f"#[cfg({predicate})]\nmod suite {{\n{SAMPLE_REAL_TEST}}}\n"}, covered=False
                )
            with self.subTest(test_fn=predicate):
                self.assert_files_cover(
                    {"integration.rs": test_fn.replace("ATTR", f"#[cfg({predicate})]")}, covered=False
                )

        for predicate in ("not(any()),", "all(),", "all(not(any()),)"):
            with self.subTest(enabled=predicate):
                self.assert_files_cover(
                    {
                        "integration.rs": f"#[cfg({predicate})]\nmod real_system_test;\n",
                        "real_system_test.rs": SAMPLE_REAL_TEST,
                    },
                    covered=True,
                )
                self.assert_files_cover(
                    {"integration.rs": test_fn.replace("ATTR", f"#[cfg({predicate})]")}, covered=True
                )

    def test_inline_module_path_attribute_relocates_out_of_line_children(self) -> None:
        self.assert_files_cover(
            {"integration.rs": '#[path = "."]\nmod suite {\n  mod child;\n}\n', "child.rs": SAMPLE_REAL_TEST},
            covered=True,
        )
        self.assert_files_cover(
            {
                "integration.rs": '#[allow(unused)]\n#[path = "nested"]\nmod other {\n  mod deep;\n}\n',
                "nested/deep.rs": SAMPLE_REAL_TEST,
            },
            covered=True,
        )
        for literal in ('r"."', 'r#"."#', '"\\x2e"'):
            with self.subTest(path_literal=literal):
                self.assert_files_cover(
                    {
                        "integration.rs": f"#[path = {literal}]\nmod suite {{\n  mod child;\n}}\n",
                        "child.rs": SAMPLE_REAL_TEST,
                    },
                    covered=True,
                )
        # In a non-mod-rs file, a top-level inline `#[path]` is relative to the file's directory.
        self.assert_files_cover(
            {
                "integration.rs": "mod sub;\n",
                "sub.rs": '#[path = "x"]\nmod inl {\n  mod leaf;\n}\n',
                "x/leaf.rs": SAMPLE_REAL_TEST,
            },
            covered=True,
        )
        self.assert_files_cover(
            {
                "integration.rs": "mod sub;\n",
                "sub.rs": '#[path = "x"]\nmod inl {\n  mod leaf;\n}\n',
                "sub/x/leaf.rs": SAMPLE_REAL_TEST,
            },
            covered=False,
        )
        # Negative control: with `#[path = "."]` Rust ignores `suite/child.rs`.
        stderr = self.assert_files_cover(
            {"integration.rs": '#[path = "."]\nmod suite {\n  mod child;\n}\n', "suite/child.rs": SAMPLE_REAL_TEST},
            covered=False,
        )
        self.assertIn("ActorContext::self_ref", stderr)

    def test_cfg_disabled_statement_block_and_helper_do_not_count(self) -> None:
        helper_pair = (
            "#[cfg({flag})]\nfn drive(ctx: &mut Ctx) {{\n  let _ = ctx.spawn();\n}}\n\n"
            "#[cfg({other})]\nfn drive(_ctx: &mut Ctx) {{}}\n\n"
        )
        bodies = {
            "let_statement": "#[cfg({flag})]\n    let _ = ctx.spawn();",
            "expression_statement": "#[cfg({flag})]\n    ctx.spawn();",
            "block": "#[cfg({flag})]\n    {{\n      let _ = ctx.spawn();\n    }}",
            "helper_body": "drive(ctx);",
            "turbofish_call": "#[cfg({flag})]\n    drive_with::<A, B>(ctx.spawn());",
            "nested_turbofish": "#[cfg({flag})]\n    drive_with::<Vec<A>, fn() -> B, C>(ctx.spawn());",
            "type_commas": "#[cfg({flag})]\n    const _: Pair<A, B> = pair(ctx.spawn());",
            "block_condition": "#[cfg({flag})]\n    if {{ ready() }} {{\n      let _ = ctx.spawn();\n    }}",
            "match_block_scrutinee": (
                "#[cfg({flag})]\n    match {{ x }} {{\n      _ => {{\n        let _ = ctx.spawn();\n      }}\n    }}"
            ),
            "for_pattern_braces": "#[cfg({flag})]\n    for S {{ a }} in items {{\n      let _ = ctx.spawn();\n    }}",
            "while_let_pattern_braces": (
                "#[cfg({flag})]\n    while let S {{ a }} = next() {{\n      let _ = ctx.spawn();\n    }}"
            ),
            "labeled_loop": (
                "#[cfg({flag})]\n    'outer: loop {{\n      let _ = ctx.spawn();\n      break 'outer;\n    }}"
            ),
            "labeled_block": "#[cfg({flag})]\n    'done: {{\n      let _ = ctx.spawn();\n    }}",
            "const_generic_signature": (
                "#[cfg({flag})]\n    fn local() -> W<{{ N + 1 }}> {{\n      let _ = ctx.spawn();\n    }}"
            ),
            "postfix_call_scrutinee": (
                "#[cfg({flag})]\n    match {{ || () }}() {{\n"
                "      _ => {{\n        let _ = ctx.spawn();\n      }}\n    }}"
            ),
            "unsafe_condition": "#[cfg({flag})]\n    if unsafe {{ true }} {{\n      let _ = ctx.spawn();\n    }}",
            "closure_params": "#[cfg({flag})]\n    |a: (), b: ()| {{\n      let _ = ctx.spawn();\n    }};",
            "closure_or_pattern": "#[cfg({flag})]\n    |(true | false): bool| {{\n      let _ = ctx.spawn();\n    }};",
            "spaced_turbofish": "#[cfg({flag})]\n    drive_with:: <A, B>(ctx.spawn());",
        }
        unrelated_macro = "#[cfg({flag})]\nmacro_rules! unused {{\n  () => {{}};\n}}\n\n"
        for flag, other, covered in (("any()", "not(any())", False), ("not(any())", "any()", True)):
            for name, body in bodies.items():
                with self.subTest(case=name, flag=flag):
                    source = SPAWN_ONLY_IN_BODY_TEST.replace("BODY", body.format(flag=flag)).replace(
                        "#[test]\n", unrelated_macro.format(flag=flag) + "#[test]\n"
                    )
                    if name == "helper_body":
                        source = helper_pair.format(flag=flag, other=other) + source
                    stderr = self.assert_files_cover({"integration.rs": source}, covered=covered)
                    if not covered:
                        self.assertIn("ActorContext::spawn", stderr)
                        self.assertNotIn("ActorContext::self_ref", stderr)

    def test_enabled_code_after_cfg_disabled_block_still_counts(self) -> None:
        bodies = {
            "match_arm_block_without_comma": (
                "match v {\n      #[cfg(any())]\n      0 => {}\n"
                "      _ => {\n        let _ = ctx.spawn();\n      }\n    }"
            ),
            "block_statement_after_if": "#[cfg(any())]\n    if true {}\n    {\n      let _ = ctx.spawn();\n    }",
            "qualified_braced_macro": "#[cfg(any())]\n    std::assert! { true }\n    let _ = ctx.spawn();",
            "numeric_comparison": "#[cfg(any())]\n    if 1<2 {}\n    let _ = ctx.spawn();",
            "const_block": "#[cfg(any())]\n    const { let _ = 1; }\n    let _ = ctx.spawn();",
        }
        for name, body in bodies.items():
            with self.subTest(case=name):
                self.assert_files_cover({"integration.rs": SPAWN_ONLY_IN_BODY_TEST.replace("BODY", body)}, covered=True)


if __name__ == "__main__":
    unittest.main()
