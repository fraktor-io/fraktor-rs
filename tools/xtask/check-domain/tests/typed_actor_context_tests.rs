// SPDX-License-Identifier: Apache-2.0
//! Tests of the decisions of `xtask typed-actor-context-tests` (#2039, #2164). The Lean target
//! `TypedActorContextTests` proves the verdicts. These tests cover the text that it does not
//! extract.

use check_domain::typed_actor_context_tests::{
  cfg::blank_disabled_code,
  cfg_value, is_real_path_test, is_test_target,
  modules::{child_modules, test_targets},
  surface::methods,
  test_code::real_path_calls,
  text::mask,
  verdict, CfgOperator, CfgValue, Declared, EntryPoint, Reached, TestPlace, Verdict,
};

fn chars(text: &str) -> Vec<char> {
  text.chars().collect()
}

fn calls(source: &str) -> Vec<String> {
  real_path_calls(&chars(source)).into_iter().collect()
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
    "#[test]\n#[ignore = \"not wired yet\"]",
    "#[ignore = \"same line\"] #[test]",
    "#[test]\n#[cfg_attr(not(feature = \"foo\"), ignore = \"nested\")]",
    "#[cfg_attr(\n  all(unix, not(miri)),\n  ignore = \"lines\"\n)]\n#[core::prelude::v1::test]",
    "#[test]\n#[cfg_attr(a, cfg_attr(b, ignore))]",
  ] {
    assert_eq!(calls(&real.replace("#[test]", attributes)), [""; 0], "{attributes}");
  }
  for attributes in
    ["#[test]\n#[cfg_attr(ignore, allow(dead_code))]", "#[test] // #[ignore]", "#[should_panic]\n#[test]"]
  {
    assert_eq!(calls(&real.replace("#[test]", attributes)), ["self_ref", "spawn"], "{attributes}");
  }
}

#[test]
fn a_helper_counts_when_a_real_test_reaches_it() {
  let helper = "fn build(ctx: &mut Ctx) {\n  deeper::<A>(ctx);\n}\nfn deeper(ctx: &mut Ctx) { ctx.spawn(); }\n";
  let with = |body: &str| calls(&format!("{helper}{}", test_with(body)));
  for reaching in ["build(ctx);", "Behaviors::setup(build);", "run(1, suite::build);"] {
    assert_eq!(with(reaching), ["self_ref", "spawn"], "{reaching}");
  }
  for other in ["", "let build = 1; Some(build);", "let mut build = 1; Some(build);", "// build(ctx);"] {
    assert_eq!(with(other), ["self_ref"], "{other}");
  }
  let stub = format!("fn stub() {{ BehaviorTestKit::new(); }}\n{}", test_with("stub();"));
  assert_eq!(calls(&stub), [""; 0]);
}

/// Statements with `#[cfg(FLAG)]` that hold `ctx.spawn()`.
const GUARDED: [&str; 20] = [
  "#[cfg(FLAG)]\n let _ = ctx.spawn();",
  "#[cfg(FLAG)]\n ctx.spawn();",
  "#[cfg(FLAG)]\n {\n let _ = ctx.spawn();\n }",
  "#[cfg(FLAG)]\n drive_with::<A, B>(ctx.spawn());",
  "#[cfg(FLAG)]\n drive_with::<Vec<A>, fn() -> B, C>(ctx.spawn());",
  "#[cfg(FLAG)]\n drive_with:: <A, B>(ctx.spawn());",
  "#[cfg(FLAG)]\n const _: Pair<A, B> = pair(ctx.spawn());",
  "#[cfg(FLAG)]\n if { ready() } { ctx.spawn(); }",
  "#[cfg(FLAG)]\n if unsafe { true } { ctx.spawn(); }",
  "#[cfg(FLAG)]\n if ready() {} else { ctx.spawn(); }",
  "#[cfg(FLAG)]\n match { x } { _ => { ctx.spawn(); } }",
  "#[cfg(FLAG)]\n match { || () }() { _ => { ctx.spawn(); } }",
  "#[cfg(FLAG)]\n for S { a } in items { ctx.spawn(); }",
  "#[cfg(FLAG)]\n while let S { a } = next() { ctx.spawn(); }",
  "#[cfg(FLAG)]\n 'outer: loop { ctx.spawn(); break 'outer; }",
  "#[cfg(FLAG)]\n 'done: { ctx.spawn(); }",
  "#[cfg(FLAG)]\n fn local() -> W<{ N + 1 }> { ctx.spawn(); }",
  "#[cfg(FLAG)]\n |a: (), b: ()| { ctx.spawn(); };",
  "#[cfg(FLAG)]\n |(true | false): bool| { ctx.spawn(); };",
  "#[allow(unused)]\n #[cfg(FLAG)]\n #[inline]\n ctx.spawn();",
];

#[test]
fn code_that_no_build_has_does_not_count() {
  for statement in GUARDED {
    assert_eq!(calls(&test_with(&statement.replace("FLAG", "any()"))), ["self_ref"], "{statement}");
    assert_eq!(calls(&test_with(&statement.replace("FLAG", "not(any())"))), ["self_ref", "spawn"], "{statement}");
  }
}

#[test]
fn code_after_a_disabled_block_still_counts() {
  for statement in [
    "match v { #[cfg(any())] 0 => {} _ => { ctx.spawn(); } }",
    "match v { #[cfg(any())] 0 => 1, _ => { ctx.spawn(); } }",
    "#[cfg(any())]\n if true {}\n { ctx.spawn(); }",
    "#[cfg(any())]\n std::assert! { true }\n ctx.spawn();",
    "#[cfg(any())]\n if 1<2 {}\n ctx.spawn();",
    "#[cfg(any())]\n const { let _ = 1; }\n ctx.spawn();",
    "f(#[cfg(any())] 1, ctx.spawn());",
  ] {
    assert_eq!(calls(&test_with(statement)), ["self_ref", "spawn"], "{statement}");
  }
}

#[test]
fn a_predicate_is_read_without_the_build() {
  let is_blank = |predicate: &str| {
    let code = blank_disabled_code(chars(&format!("#[cfg({predicate})] x;")));
    code.iter().all(|c| *c == ' ')
  };
  for disabled in ["any()", " any ( ) ", "any(),", "all(unix, any(),)", "all(any(),),", "false", "not(all())", "any(,)"]
  {
    assert!(is_blank(disabled), "{disabled}");
  }
  for enabled in
    ["test", "all()", "not(any())", "any(unix, any())", "not()", "not(any(), any())", "true", "any(", "x()"]
  {
    assert!(!is_blank(enabled), "{enabled}");
  }
}

#[test]
fn an_inner_cfg_disables_its_file_or_module() {
  let real = test_with("ctx.spawn();");
  for source in [
    format!("#![allow(unused)]\n#![cfg(any())]\n{real}"),
    format!("mod suite {{\n  #![cfg(any())]\n{real}}}\n"),
    format!("#[cfg(any())]\nmod suite {{\n{real}}}\n"),
  ] {
    assert_eq!(calls(&source), [""; 0], "{source}");
  }
  for attribute in ["#![cfg(not(any()))]", "#![cfg(test)]", "#![allow(dead_code)]"] {
    assert_eq!(calls(&format!("mod suite {{\n {attribute}\n{real}}}\n")), ["self_ref", "spawn"], "{attribute}");
  }
}

fn children(source: &str) -> Vec<(bool, String)> {
  let modules = child_modules(&chars(source)).into_iter();
  modules.map(|child| (child.from_file_directory, [child.directories.join("/"), child.name].join(">"))).collect()
}

#[test]
fn child_modules_know_the_way_through_inline_modules() {
  let child = |from_file: bool, way: &str| (from_file, way.to_owned());
  assert_eq!(children("mod a;\npub(crate) mod b;\n// mod c;\nfn f() { mod d; }\n#[cfg(any())]\nmod e;\n"), [
    child(false, ">a"),
    child(false, ">b")
  ]);
  assert_eq!(children("mod outer { pub mod inner { mod leaf; } mod next; }"), [
    child(false, "outer/inner>leaf"),
    child(false, "outer>next")
  ]);
  for literal in [r#""x""#, r#"r"x""#, r##"r#"x"#"##, r#""\x78""#, r#""\u{78}""#, "\"\\\n   x\""] {
    let source = format!("#[allow(unused)]\n#[path = {literal}]\nmod m {{ #[path = \"y\"] mod n {{ mod o; }} }}");
    assert_eq!(children(&source), [child(true, "x/y>o")], "{literal}");
  }
  assert_eq!(children("mod m { #[path = \"y\"] mod n { mod o; } }"), [child(false, "m/y>o")]);
}

#[test]
fn the_manifest_names_its_test_targets() {
  let manifest =
    "[package]\nautotests = false # why\n\n[[test]]\nname = \"a\"\npath = \"tests/a.rs\"\n[[bench]]\npath = \
                  \"b.rs\"\n[[test]]\n path=\"tests/c.rs\" \npath = \"\"\n";
  let targets = test_targets(manifest);
  assert!(!targets.autotests);
  assert_eq!(targets.paths, ["tests/a.rs", "tests/c.rs"]);
  for manifest in ["", "[package]\nautotests = true", "[features]\nautotests = false", "[package]\nautotests = falsey"]
  {
    assert!(test_targets(manifest).autotests, "{manifest}");
  }
}

#[test]
fn verdicts_match_the_proven_rules() {
  let value = |operator, arguments: &[CfgValue]| cfg_value(operator, arguments);
  assert_eq!(value(CfgOperator::All, &[CfgValue::Unknown, CfgValue::False]), CfgValue::False);
  assert_eq!(value(CfgOperator::Any, &[CfgValue::Unknown, CfgValue::False]), CfgValue::Unknown);
  assert_eq!(value(CfgOperator::Not, &[CfgValue::False, CfgValue::False]), CfgValue::Unknown);

  assert!(is_test_target(false, true, TestPlace::Elsewhere));
  assert!(is_test_target(true, false, TestPlace::DirectoryMain));
  assert!(!is_test_target(true, false, TestPlace::Elsewhere));
  assert!(!is_test_target(false, false, TestPlace::TopLevel));

  let (real, stub) = ((true, false), (false, true));
  let counts = |ignored, bodies: &[(bool, bool)]| {
    let body = |&(actor_test_kit, behavior_test_kit): &(bool, bool)| Reached { actor_test_kit, behavior_test_kit };
    is_real_path_test(ignored, &bodies.iter().map(body).collect::<Vec<_>>())
  };
  assert!(counts(false, &[(false, false), real]));
  assert!(!counts(false, &[real, stub]) && !counts(true, &[real]) && !counts(false, &[]));

  let point = |declared, called| EntryPoint { declared, called };
  let (tested, delegated) = (point(Declared::Trait, true), point(Declared::DelegatedTrait, false));
  assert_eq!(verdict(&[tested, delegated]), Verdict::Covered { required: 1 });
  assert_eq!(verdict(&[delegated]), Verdict::NoEntryPoint);
  let untested = point(Declared::DynMethod, false);
  assert_eq!(verdict(&[tested, untested, delegated]), Verdict::Missing { required: 2, missing: 1 });
}
