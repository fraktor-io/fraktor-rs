// SPDX-License-Identifier: Apache-2.0
//! Tests of the decisions of `xtask typed-actor-context-tests` (#2039, #2164). The Lean target
//! `TypedActorContextTests` proves the verdicts. These tests cover the text that it does not
//! extract.

use check_domain::typed_actor_context_tests::{
  is_real_path_test,
  surface::methods,
  test_code::{mentions_cfg, tests},
  text::mask,
  verdict,
  wiring::{harness_modules, manifest_tests},
  Declared, EntryPoint, Harness, TestBody, TestFile, Verdict,
};

const PLAIN: Harness = Harness { in_manifest: true, mentions_cfg: false };
const BUILT: TestFile = TestFile { in_manifest: true, in_harness: false, mentions_cfg: false };

fn chars(text: &str) -> Vec<char> {
  text.chars().collect()
}

/// The calls that count in a file that Cargo builds.
fn calls(source: &str) -> Vec<String> {
  let source = chars(source);
  let file = TestFile { mentions_cfg: mentions_cfg(&source), ..BUILT };
  let real = tests(&source).into_iter().filter(|test| is_real_path_test(PLAIN, file, test.body));
  let mut calls: Vec<_> = real.flat_map(|test| test.calls).collect();
  calls.sort();
  calls
}

/// A test on a real actor system with `body` in its behavior.
fn test_with(body: &str) -> String {
  format!(
    "#[test]\nfn runs() {{\n  let kit = ActorTestKit::new(\"T\");\n  kit.spawn(Behaviors::receive(|ctx, _: ()| {{\n    \
     {body}\n    let _ = ctx.self_ref();\n    Behaviors::same()\n  }}));\n}}\n"
  )
}

#[test]
fn comments_and_literals_are_masked_in_place() {
  for (source, masked) in [
    ("a // b\nc", "a     \nc"),
    ("a /* /* x */ \n */ b", "a            \n    b"),
    ("a /* b", "a     "),
    (r#"f("a\"b", 1)"#, r#"f(      , 1)"#),
    (r##"r#"a"b"# c"##, "         c"),
    (r#"br"a" cr"b" xr"c""#, "            xr   "),
    (r"'a' '\n' '\x41' '\u{1F}' 'outer: '", "                         'outer: '"),
    ("\"é\" é", "    é"),
  ] {
    assert_eq!(mask(&chars(source)).into_iter().collect::<String>(), masked, "{source}");
  }
}

#[test]
fn methods_are_those_of_the_trait_and_the_public_ones_of_dyn_context() {
  let source = "pub trait ActorContext<T: 'static>: Any {\n  fn self_ref(&self);\n  fn spawn_child(&mut self) { fn inner() {} \
                }\n  // fn gone(&self);\n}\npub trait ActorContextExt { fn other(&self); }\nimpl<T> dyn ActorContext<T> + \
                '_ {\n  pub fn spawn<U>(&mut self) { self.spawn_child(); self.helper() }\n  pub async unsafe fn \
                stop(&self) {}\n  fn private(&self) { self.self_ref(); }\n  pub(crate) fn hidden(&self) {}\n}\nimpl \
                ActorContext<T> for Real { pub fn nothing(&self) {} }\n";
  let found: Vec<_> = methods(&chars(source)).into_iter().map(|method| (method.name, method.declared)).collect();
  let expected = [
    ("self_ref", Declared::Trait),
    ("spawn_child", Declared::DelegatedTrait),
    ("spawn", Declared::DynMethod),
    ("stop", Declared::DynMethod),
  ];
  assert_eq!(found, expected.map(|(name, declared)| (name.to_owned(), declared)));
  assert!(methods(&chars("pub struct ActorContext;")).is_empty());
}

#[test]
fn calls_count_on_a_context_only() {
  let body = "child_ctx . a(); context.b::<X>(); my_context.c(); ActorContext::d(x); kit.e(); ctx.f; xctx.g(); \
              éa_ctx.h(); \"ctx.i()\"; ctx.j /* */ ();";
  assert_eq!(calls(&test_with(body)), ["a", "b", "c", "d", "j", "self_ref"]);
}

#[test]
fn a_test_counts_when_it_runs_on_a_real_actor_system() {
  let real = test_with("ctx.spawn();");
  assert_eq!(calls(&real), ["self_ref", "spawn"]);
  for stub in [
    real.replace("ActorTestKit", "BehaviorTestKit"),
    real.replace("ActorTestKit::new", "TestKit::new"),
    real.replace("ctx.spawn();", "ctx.spawn(); BehaviorTestKit::new();"),
    real.replace("#[test]", "#[tokio::test]"),
  ] {
    assert_eq!(calls(&stub), [""; 0], "{stub}");
  }
}

#[test]
fn an_ignored_test_does_not_count() {
  let real = test_with("ctx.spawn();");
  for attributes in [
    "#[test]\n#[ignore]",
    "#[test]\n#[ignore = \"not wired } yet\"]",
    "#[ignore = \"same line\"] #[test]",
    "#[ignore]\n#[should_panic]\n// why\n#[test]",
  ] {
    assert_eq!(calls(&real.replace("#[test]", attributes)), [""; 0], "{attributes}");
    let after_another = format!("fn ignore() {{}}\n{real}{}", real.replace("#[test]", attributes));
    assert_eq!(calls(&after_another), ["self_ref", "spawn"], "{attributes}");
  }
  for attributes in ["#[test] // #[ignore]", "#[should_panic = \"ignore\"]\n#[test]"] {
    assert_eq!(calls(&real.replace("#[test]", attributes)), ["self_ref", "spawn"], "{attributes}");
  }
}

#[test]
fn a_test_counts_by_its_own_body_alone() {
  let helper = "fn build(ctx: &mut Ctx) { ctx.spawn(); }\nfn kit() -> ActorTestKit { ActorTestKit::new() }\n";
  assert_eq!(calls(&format!("{helper}{}", test_with("build(ctx);"))), ["self_ref"]);
  let without_kit = test_with("ctx.spawn();").replace("ActorTestKit::new(\"T\")", "kit()");
  assert_eq!(calls(&format!("{helper}{without_kit}{helper}")), [""; 0]);
}

#[test]
fn no_test_counts_in_a_file_that_mentions_cfg() {
  let real = test_with("ctx.spawn();");
  for source in [
    format!("#![cfg(any())]\n{real}"),
    format!("{real}#[cfg(test)]\nfn other() {{}}\n"),
    real.replace("#[test]", "#[test]\n#[cfg_attr(miri, ignore)]"),
    test_with("if cfg!(miri) { ctx.spawn(); }"),
    test_with("cfg_select! { unix => { ctx.spawn(); } _ => {} }"),
  ] {
    assert_eq!(calls(&source), [""; 0], "{source}");
  }
  for source in [format!("// #[cfg(any())]\n{real}"), test_with("let _ = (\"cfg\", my_cfg); ctx.spawn();")] {
    assert_eq!(calls(&source), ["self_ref", "spawn"], "{source}");
  }
}

#[test]
fn the_manifest_names_files_in_its_test_tables() {
  let manifest = "[package]\nautotests = false\npath = \"tests/no.rs\"\n\n[[test]]\nname = \"a\"\npath = \
                  \"tests/a.rs\"\n[[bench]]\npath = \"tests/b.rs\"\n[[test]]\r\n  path = \"tests/c.rs\"  \r\n# path = \
                  \"tests/d.rs\"\npath = \"src/e.rs\"\n";
  assert_eq!(manifest_tests(manifest).into_iter().collect::<Vec<_>>(), ["a", "c"]);
}

#[test]
fn the_manifest_may_space_a_path_as_it_likes() {
  for path in ["path = \"tests/a.rs\"", "path=\"tests/a.rs\"", "path  =\"tests/a.rs\"", "path=\t\"tests/a.rs\""] {
    let names = manifest_tests(&format!("[[test]]\nname=\"x\"\n{path}\n"));
    assert_eq!(names.into_iter().collect::<Vec<_>>(), ["a"], "{path}");
  }
  for other in ["paths = \"tests/a.rs\"", "name = \"tests/a.rs\"", "path = \"src/a.rs\"", "path"] {
    assert!(manifest_tests(&format!("[[test]]\n{other}\n")).is_empty(), "{other}");
  }
}

#[test]
fn the_harness_names_files_in_plain_lines_at_its_top_level() {
  let harness = "//! Docs.\n#![allow(dead_code)]\n\nmod support {\n  mod inner;\n}\n\nmod a; // why\nmod b;\n// mod \
                 c;\n/*\nmod d;\n*/\n#[cfg(any())]\nmod e;\n#[path = \"x.rs\"]\n\n// moved\nmod f;\nmod g;\nmod h {}\n";
  assert_eq!(harness_modules(&chars(harness)).into_iter().collect::<Vec<_>>(), ["a", "b", "g"]);
}

#[test]
fn verdicts_match_the_proven_rules() {
  let real = TestBody { ignored: false, actor_test_kit: true, behavior_test_kit: false };
  let named = |in_manifest, in_harness| TestFile { in_manifest, in_harness, mentions_cfg: false };
  for harness in [PLAIN, Harness { in_manifest: false, ..PLAIN }, Harness { mentions_cfg: true, ..PLAIN }] {
    assert!(is_real_path_test(harness, named(true, false), real), "{harness:?}");
    assert_eq!(is_real_path_test(harness, named(false, true), real), harness == PLAIN, "{harness:?}");
    assert!(!is_real_path_test(harness, named(false, false), real), "{harness:?}");
  }
  assert!(!is_real_path_test(PLAIN, TestFile { mentions_cfg: true, ..BUILT }, real));
  for other in [TestBody { ignored: true, ..real }, TestBody { actor_test_kit: false, ..real }, TestBody {
    behavior_test_kit: true,
    ..real
  }] {
    assert!(!is_real_path_test(PLAIN, BUILT, other), "{other:?}");
  }

  let point = |declared, called| EntryPoint { declared, called };
  let (tested, delegated) = (point(Declared::Trait, true), point(Declared::DelegatedTrait, false));
  assert_eq!(verdict(&[tested, delegated]), Verdict::Covered { required: 1 });
  assert_eq!(verdict(&[delegated]), Verdict::NoEntryPoint);
  let untested = point(Declared::DynMethod, false);
  assert_eq!(verdict(&[tested, untested, delegated]), Verdict::Missing { required: 2, missing: 1 });
}
