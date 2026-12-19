// SPDX-License-Identifier: Apache-2.0
//! Each state specifies a Rust source shape, a registered path and the expected CLI verdict.
use std::{collections::BTreeMap, fs, path::Path};

use serde_json::{json, Value};
use trace_read_domain::Context;
use workflow_verify::xtask_cli;

fn runner_source(route: &str, same: bool) -> (String, Context) {
  let spec = if same { "trace.qnt" } else { "other.qnt" };
  if matches!(route, "attribute" | "notDriver") {
    let result = if route == "attribute" { "impl Driver" } else { "()" };
    return (
      format!(r#"#[quint_test(spec = "{spec}", test = "trace.qnt")] fn replay() -> {result} {{ make() }}"#),
      Context::Quint,
    );
  }
  let declaration = if route == "nonConst" { "static" } else { "const" };
  let body = match route {
    | "config" | "nonConst" => {
      "let config = TestRunner { gen_config: TestConfig { spec: SPEC.to_string() } }; run_test(driver, config);"
    },
    | "quoted" => r#"run_test(driver, TestRunner { gen_config: TestConfig { spec: "trace.qnt".to_string() } });"#,
    | "elseOuter" => "let c = build(); if let Some(c) = other() {} else { run_test(driver, c); }",
    | "forOuter" => "let c = build(); for c in [run_test(driver, c)] {}",
    | "ifOuter" => "let c = build(); if let Ok(c) = run_test(driver, c) {}",
    | "whileOuter" => "let c = build(); while let Ok(c) = run_test(driver, c) { break; }",
    | "nestedBuild" => {
      r#"fn build() -> Config { Config { gen_config: RunConfig { spec: SPEC.into() } } } let cfg = build(); run_test(driver, cfg);"#
    },
    | "localBuild" => "let build = || other(); run_test(driver, build());",
    | "unusedNamed" => "let config = named_mbt_config(SPEC, run, seed);",
    | "loopShadow" => "let config = build(); for config in [other()] { run_test(driver, config); }",
    | "tupleShadow" => "let config = build(); let (config, _) = (other(), 0); run_test(driver, config);",
    | "closureShadow" => "let config = build(); [other()].map(|config| run_test(driver, config));",
    | "restored" => "let config = build(); { let (config, _) = (other(), 0); } run_test(driver, config);",
    | "innerSpec" | "returned" | "shadowSpec" => "run_test(driver, build());",
    | "callback" => "rejected_as_named(name, driver, None, differs, play);",
    | "into" => "play(driver);",
    | "unusedConfig" => {
      "let config = TestRunner { gen_config: TestConfig { spec: SPEC.to_string() } }; run_test(driver, other);"
    },
    | "wrongField" => {
      r#"run_test(driver, TestRunner { gen_config: TestConfig { spec: "other.qnt".to_string(), seed: SPEC.to_string() } });"#
    },
    | "wrongType" => "run_test(driver, TestRunner { gen_config: Other { spec: SPEC.to_string() } });",
    | _ => return (copy_source(route, spec), Context::Quint),
  };
  let (spec, shadow) = match route {
    | "shadowSpec" => (spec, r#"const SPEC: &str = "other.qnt";"#),
    | "innerSpec" => ("other.qnt", r#"const SPEC: &str = "trace.qnt";"#),
    | _ => (spec, ""),
  };
  let code = format!(
    r#"{declaration} SPEC: &str = "{spec}";
    fn play(driver: D) {{ run_test(driver, Config {{ gen_config: RunConfig {{ spec: "{spec}".into() }} }}); }}
    fn build() -> Config<RunConfig> {{ {shadow} Config {{ gen_config: RunConfig {{ spec: String::from(SPEC) }} }} }}
    #[test] fn replay() {{ {body} }}"#
  );
  (code, Context::Quint)
}

fn copy_source(route: &str, spec: &str) -> String {
  let (before, after) = match route {
    | "nestedSource" => ("{", ""),
    | "nestedPath" => ("", "{"),
    | "maskedSource" => ("{ let source = other();", ""),
    | "maskedPath" => ("", "{ let path = other();"),
    | "tupleSource" => ("let (source, _) = (other(), 0);", ""),
    | "elseSource" => ("let Some(source) = other() else { panic!() };", ""),
    | "structSource" => ("let Values { source } = other();", ""),
    | "tuplePath" => ("", "let (path, _) = (other(), 0);"),
    | "elsePath" => ("", "let Some(path) = other() else { panic!() };"),
    | "structPath" => ("", "let Values { path } = other();"),
    | "mutant" | "unrelated" | "positiveCopy" => ("", ""),
    | _ => panic!("unknown route {route}"),
  };
  let close = if before.starts_with('{') || after.starts_with('{') { "}" } else { "" };
  let input = if route == "unrelated" { "other" } else { "source" };
  format!(
    r#"const SPEC: &str = "{spec}";
    #[test] fn replay() {{
      let mut source = fs::read_to_string(SPEC).expect("read");
      let path = dir.join("copy.qnt");
      {before}
      fs::write(&path, without_expects(&{input})).expect("write");
      {after}
      let config = runner::Config {{ gen_config: runner::TestConfig {{
        spec: path.to_str().expect("path").to_string() }} }};
      runner::run_test(driver, config); {close}
    }}"#
  )
}

/// Dead code, runner names the file defines itself, and their live twins (#1329).
fn reach_source(route: &str, same: bool) -> Option<(String, Context)> {
  let spec = if same { "trace.qnt" } else { "other.qnt" };
  let fixture = if same { "trace.json" } else { "other.json" };
  let call = format!(r#"run_mbt("{spec}")"#);
  let run = format!("{call};");
  let read = format!(r#"check(include_str!("{fixture}"));"#);
  let build =
    format!(r#"fn build() -> Config<RunConfig> {{ Config {{ gen_config: RunConfig {{ spec: "{spec}".into() }} }} }}"#);
  let load = format!("fn load() {{ {run} }}");
  let (items, body, context) = match route {
    | "calledClosure" => (String::new(), format!("let play = || {run} play();"), Context::Quint),
    | "passedClosure" => (String::new(), format!("let play = || {run} go(play);"), Context::Quint),
    | "argumentClosure" => (String::new(), format!("go(|| {call});"), Context::Quint),
    | "guardedReturn" => (String::new(), format!("if ready() {{ return; }} {run}"), Context::Quint),
    | "beforeReturn" => (String::new(), format!("{run} return;"), Context::Quint),
    | "cfgTest" => (String::new(), format!("#[cfg(test)] {run}"), Context::Quint),
    | "cfgNotAny" => (String::new(), format!("#[cfg(not(any()))] {run}"), Context::Quint),
    | "ifTrue" => (String::new(), format!("if true {{ {run} }}"), Context::Quint),
    | "importedRunner" => ("use support::run_mbt;".to_owned(), run, Context::Quint),
    | "ifFalse" => (String::new(), format!("if false {{ {run} }}"), Context::Quint),
    | "elseOfTrue" => (String::new(), format!("if true {{ check(0); }} else {{ {run} }}"), Context::Quint),
    | "whileFalse" => (String::new(), format!("while false {{ {run} }}"), Context::Quint),
    | "cfgAny" => (String::new(), format!("#[cfg(any())] {run}"), Context::Quint),
    | "cfgNotAll" => (String::new(), format!("#[cfg(not(all()))] {run}"), Context::Quint),
    | "cfgMacro" | "cfgUnshadowed" => (String::new(), format!("if cfg!(any()) {{ {run} }}"), Context::Quint),
    | "cfgShadowed" => (
      r#"macro_rules! cfg { ($($t:tt)*) => { true } }"#.to_owned(),
      format!("if cfg!(any()) {{ {run} }}"),
      Context::Quint,
    ),
    | "cfgImport" => ("use support::cfg;".to_owned(), format!("if cfg!(any()) {{ {run} }}"), Context::Quint),
    | "cfgHelper" => (format!("#[cfg(any())] {load}"), "load();".to_owned(), Context::Quint),
    | "cfgArm" => {
      (String::new(), format!("match ready() {{ #[cfg(any())] _ => {{ {run} }} _ => () }}"), Context::Quint)
    },
    | "uncalledClosure" => (String::new(), format!("let play = || {run}"), Context::Quint),
    | "statementClosure" => (String::new(), format!("|| {call};"), Context::Quint),
    | "afterReturn" => (String::new(), format!("return; {run}"), Context::Quint),
    | "afterPanic" | "panicUnshadowed" => (String::new(), format!(r#"panic!("stop"); {run}"#), Context::Quint),
    | "panicStdImport" => ("use std::panic;".to_owned(), format!(r#"panic!("stop"); {run}"#), Context::Quint),
    // A block that invokes a macro other than a standard one as a statement resolves no runner name
    // (#1825), so the shapes that reach past a `panic!` that is not the standard one read a fixture.
    | "panicShadowed" => {
      (r#"macro_rules! panic { ($($t:tt)*) => {{}} }"#.to_owned(), format!(r#"panic!("x"); {read}"#), Context::Fixture)
    },
    | "panicImport" => ("use support::panic;".to_owned(), format!(r#"panic!("x"); {read}"#), Context::Fixture),
    | "panicShadowedBody" => (
      String::new(),
      format!("{} panic!(\"x\"); {read}", r#"macro_rules! panic { ($($t:tt)*) => {{}} }"#),
      Context::Fixture,
    ),
    | "panicUnresolved" => (String::new(), format!(r#"support::panic!("x"); {read}"#), Context::Fixture),
    | "panicStdQualified" => (String::new(), format!(r#"std::panic!("x"); {run}"#), Context::Quint),
    | "panicShadowedStd" => (
      r#"macro_rules! panic { ($($t:tt)*) => {{}} }"#.to_owned(),
      format!(r#"std::panic!("x"); {run}"#),
      Context::Quint,
    ),
    | "deadHelper" => (load, "if false { load(); }".to_owned(), Context::Quint),
    | "closureHelper" => (load, "let play = || load();".to_owned(), Context::Quint),
    | "deadRunTest" => (build, "return; run_test(driver, build());".to_owned(), Context::Quint),
    | "moduleRunner" => ("fn run_mbt(_: &str) {}".to_owned(), run, Context::Quint),
    | "moduleRunTest" => {
      (format!("fn run_test<D, C>(_: D, _: C) {{}} {build}"), "run_test(driver, build());".to_owned(), Context::Quint)
    },
    | "moduleNamed" => (
      "fn named_mbt_config(_: &str, _: &str, _: &str) -> u8 { 0 }".to_owned(),
      format!(r#"run_test(driver, named_mbt_config("{spec}", "run", "seed"));"#),
      Context::Quint,
    ),
    | "renamedRunner" => ("use support::noop as run_mbt;".to_owned(), run, Context::Quint),
    | "staticRunner" => ("static run_mbt: fn(&str) = noop;".to_owned(), run, Context::Quint),
    | "nestedOther" => {
      (build, "fn build() -> Config<RunConfig> { other() } run_test(driver, build());".to_owned(), Context::Quint)
    },
    | "stubRunTest" => {
      (build, "fn run_test<D, C>(_: D, _: C) {} run_test(driver, build());".to_owned(), Context::Quint)
    },
    | "callbackShadow" => (
      format!(
        r#"fn play(driver: D) {{ run_test(driver, Config {{ gen_config: RunConfig {{ spec: "{spec}".into() }} }}); }}"#
      ),
      "let play = |d| other(d); rejected_as_named(name, driver, None, differs, play);".to_owned(),
      Context::Quint,
    ),
    | "closureCaptured" => (
      format!("{build} fn other() -> Config<RunConfig> {{ unknown() }}"),
      "let config = build(); let play = || run_test(driver, config); let config = other(); play();".to_owned(),
      Context::Quint,
    ),
    | "closureRebound" => (
      format!("{build} fn other() -> Config<RunConfig> {{ unknown() }}"),
      "let config = other(); let play = || run_test(driver, config); let config = build(); play();".to_owned(),
      Context::Quint,
    ),
    | "cfgReturn" => (String::new(), format!(r#"#[cfg(feature = "x")] return; {run}"#), Context::Quint),
    | "cfgTry" => (String::new(), format!("#[cfg(any())] {call}?;"), Context::Quint),
    | "tailClosure" => (String::new(), format!("let play = {{ || {call} }}; play();"), Context::Quint),
    | "qualifiedNamed" => (
      "fn named_mbt_config(_: &str, _: &str, _: &str) -> u8 { 0 }".to_owned(),
      format!(r#"run_test(driver, support::named_mbt_config("{spec}", "run", "seed"));"#),
      Context::Quint,
    ),
    | "macroPatternClosure" => {
      (String::new(), format!("let play = || {call}; assert!(matches!(play(), Ok(x) if x > 0));"), Context::Quint)
    },
    | "cfgDeadReturn" => (String::new(), format!("#[cfg(any())] return; {run}"), Context::Quint),
    | "wrapperRunner" => ("fn run_mbt(spec: &str) { support::run_mbt(spec); }".to_owned(), run, Context::Quint),
    | "wrapperChain" => (
      "fn replay_mbt(spec: &str) { support::run_mbt(spec); } fn run_mbt(spec: &str) { replay_mbt(spec); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperToStub" => {
      ("fn run_test(_: &str) {} fn run_mbt(spec: &str) { run_test(spec); }".to_owned(), run, Context::Quint)
    },
    | "wrapperSelf" => ("fn run_mbt(spec: &str) { self::run_mbt(spec); }".to_owned(), run, Context::Quint),
    | "wrapperCrateSelf" => ("fn run_mbt(spec: &str) { crate::run_mbt(spec); }".to_owned(), run, Context::Quint),
    | "wrapperCycle" => (
      "fn run_mbt(spec: &str) { replay_mbt(spec); } fn replay_mbt(spec: &str) { run_mbt(spec); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "selfQualifiedSupport" => (String::new(), format!("self::{run}"), Context::Quint),
    | "selfQualifiedStub" => ("fn run_mbt(_: &str) {}".to_owned(), format!("self::{run}"), Context::Quint),
    | "selfQualifiedConst" => ("const run_mbt: fn(&str) = noop;".to_owned(), format!("self::{run}"), Context::Quint),
    | "crateQualifiedStub" => ("fn run_mbt(_: &str) {}".to_owned(), format!("crate::{run}"), Context::Quint),
    | "wrapperNestedFn" => {
      ("fn run_mbt(spec: &str) { fn replay_mbt(_: &str) {} replay_mbt(spec); }".to_owned(), run, Context::Quint)
    },
    | "wrapperLetClosure" => {
      ("fn run_mbt(spec: &str) { let replay_mbt = |_: &str| {}; replay_mbt(spec); }".to_owned(), run, Context::Quint)
    },
    | "wrapperParamShadow" => (
      "fn run_mbt(spec: &str, replay_mbt: fn(&str)) { replay_mbt(spec); }".to_owned(),
      format!(r#"run_mbt("{spec}", noop);"#),
      Context::Quint,
    ),
    | "rawStub" => {
      ("fn r#replay_mbt(_: &str) {} fn run_mbt(spec: &str) { replay_mbt(spec); }".to_owned(), run, Context::Quint)
    },
    | "wrapperModStub" => (
      "mod stub { pub fn run_test(_: &str) {} } fn run_mbt(spec: &str) { stub::run_test(spec); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "modStubCall" => ("mod stub { pub fn run_mbt(_: &str) {} }".to_owned(), format!("stub::{run}"), Context::Quint),
    | "modStubImport" => ("mod stub { pub fn run_mbt(_: &str) {} } use stub::run_mbt;".to_owned(), run, Context::Quint),
    | "assocStub" => ("struct S; impl S { fn run_mbt(_: &str) {} }".to_owned(), format!("S::{run}"), Context::Quint),
    | "crateStub" => ("fn run_mbt(_: &str) {}".to_owned(), format!("crate::{run}"), Context::Quint),
    | "selfWrapperLive" => {
      ("fn run_mbt(spec: &str) { support::run_mbt(spec); }".to_owned(), format!("self::{run}"), Context::Quint)
    },
    | "wrapperSelfForwardLive" => (
      "fn replay_mbt(spec: &str) { support::run_mbt(spec); } fn run_mbt(spec: &str) { self::replay_mbt(spec); }"
        .to_owned(),
      run,
      Context::Quint,
    ),
    | "wildClosure" => (String::new(), format!("let _ = || {call};"), Context::Quint),
    | "parenClosure" => (String::new(), format!("let play = (|| {call});"), Context::Quint),
    | "localRejected" => (
      format!(
        r#"fn play(driver: D) {{ run_test(driver, Config {{ gen_config: RunConfig {{ spec: "{spec}".into() }} }}); }}
        fn rejected_as_named(a: A, b: B, c: C, d: D, f: F) {{ inner(f) }}"#
      ),
      "rejected_as_named(name, driver, None, differs, play);".to_owned(),
      Context::Quint,
    ),
    | "cfgAttrPanic" => (String::new(), format!("#[cfg_attr(all(), cfg(any()))] panic!(); {read}"), Context::Fixture),
    | "manyClosures" => (String::new(), format!("{} {run}", "let c = || ();".repeat(40)), Context::Quint),
    | "deadWrapper" => {
      ("fn run_mbt(spec: &str) { if false { support::run_mbt(spec); } }".to_owned(), run, Context::Quint)
    },
    | "fixtureCalled" => (String::new(), format!("let load = || {read} load();"), Context::Fixture),
    | "fixtureIfFalse" => (
      format!(r#"const DATA: [&str; 1] = [include_str!("{fixture}")];"#),
      "if false { for row in DATA { check(row); } }".to_owned(),
      Context::Fixture,
    ),
    | "fixtureAfterReturn" => (String::new(), format!("return; {read}"), Context::Fixture),
    | "fixtureClosure" => (String::new(), format!("let load = || {read}"), Context::Fixture),
    | "fixtureCfg" => (String::new(), format!("#[cfg(any())] {read}"), Context::Fixture),
    | _ => return None,
  };
  Some((format!("{items}\n#[test]\nfn replay() {{ {body} }}"), context))
}

fn macro_scope_source(route: &str, same: bool) -> Option<(String, Context)> {
  let spec = if same { "trace.qnt" } else { "other.qnt" };
  let fixture = if same { "trace.json" } else { "other.json" };
  let call = format!(r#"run_mbt("{spec}")"#);
  let read = format!(r#"check(include_str!("{fixture}"))"#);
  let panic_macro = r#"macro_rules! panic { ($($t:tt)*) => {{}} }"#;
  let cfg_macro = r#"macro_rules! cfg { ($($t:tt)*) => { true } }"#;
  let include_macro = r#"macro_rules! include_str { ($e:expr) => { "" }; }"#;
  let code = match route {
    | "panicSiblingMacro" => {
      format!("fn other() {{ {panic_macro} }}\n#[test]\nfn replay() {{ panic!(\"x\"); {call}; }}")
    },
    | "panicChildMacro" => {
      format!("mod other {{ {panic_macro} }}\n#[test]\nfn replay() {{ panic!(\"x\"); {call}; }}")
    },
    | "panicLateMacro" => format!("#[test]\nfn replay() {{ panic!(\"x\"); {call}; }}\n{panic_macro}"),
    | "panicBlockExited" => {
      format!("#[test]\nfn replay() {{ {{ {panic_macro} }} panic!(\"x\"); {call}; }}")
    },
    | "panicNestedBlock" => {
      format!("#[test]\nfn replay() {{ {{ {panic_macro} panic!(\"x\"); {read}; }} }}")
    },
    | "cfgSiblingMacro" => {
      format!("fn other() {{ {cfg_macro} }}\n#[test]\nfn replay() {{ if cfg!(any()) {{ {call}; }} }}")
    },
    | "includeSiblingMacro" => {
      format!("fn other() {{ {include_macro} }}\n#[test]\nfn replay() {{ {read}; }}")
    },
    | "cfgDisabledPanicModule" => {
      format!("#[cfg(any())]\nmod other {{ {panic_macro} }}\n#[test]\nfn replay() {{ panic!(\"x\"); {call}; }}")
    },
    | "cfgDisabledIncludeModule" => {
      format!("#[cfg(any())]\nmod other {{ {include_macro} }}\n#[test]\nfn replay() {{ {read}; }}")
    },
    | "cfgDisabledPanicFn" => {
      format!("#[cfg(any())]\nfn other() {{ {panic_macro} }}\n#[test]\nfn replay() {{ panic!(\"x\"); {call}; }}")
    },
    | "cfgDisabledPanicBlock" => {
      format!("#[test]\nfn replay() {{ #[cfg(any())] {{ {panic_macro} }} panic!(\"x\"); {call}; }}")
    },
    | "cfgDisabledUseModule" => {
      format!("#[cfg(any())]\nmod other {{ use support::panic; }}\n#[test]\nfn replay() {{ panic!(\"x\"); {call}; }}")
    },
    | "cfgEnabledPanicMacro" => {
      format!("#[cfg(all())]\n{panic_macro}\n#[test]\nfn replay() {{ panic!(\"x\"); {read}; }}")
    },
    | _ => return None,
  };
  Some((
    code,
    if matches!(route, "includeSiblingMacro" | "cfgDisabledIncludeModule" | "panicNestedBlock" | "cfgEnabledPanicMacro")
    {
      Context::Fixture
    } else {
      Context::Quint
    },
  ))
}

/// Shapes that reach a runner name through a glob, an alias, a `<T>::` path or a raw rename in one
/// file (#1825).
fn forward_source(route: &str, same: bool) -> Option<(String, Context)> {
  let spec = if same { "trace.qnt" } else { "other.qnt" };
  let run = format!(r#"run_mbt("{spec}");"#);
  let stub = "mod stub { pub fn run_mbt(_: &str) {} pub fn run_test(_: &str) {} }";
  let define = "macro_rules! define { ($name:ident) => { fn $name(_: &str) {} }; }";
  let (items, body) = match route {
    | "globSelfStub" => (format!("{stub} use self::stub::*;"), run),
    | "bodyGlobStub" => (stub.to_owned(), format!("use stub::*; {run}")),
    | "wrapperGlobStub" => (format!("{stub} fn run_mbt(spec: &str) {{ use stub::*; run_test(spec); }}"), run),
    | "aliasStub" => (format!("{stub} use stub as s;"), format!("s::{run}")),
    | "qselfStub" => ("struct S; impl S { fn run_mbt(_: &str) {} }".to_owned(), format!("<S>::{run}")),
    | "rawRename" => ("fn helper(_: &str) {} use self::helper as r#run_mbt;".to_owned(), run),
    | "modRenameExtern" => ("mod m { pub use support::noop as run_mbt; }".to_owned(), format!("m::{run}")),
    | "globRenameExtern" => ("mod m { pub use support::noop as run_mbt; } use self::m::*;".to_owned(), run),
    | "foreignFn" => (r#"extern "C" { fn run_mbt(_: &str); }"#.to_owned(), format!("unsafe {{ {run} }}")),
    | "missingGlob" => ("mod gone; use self::gone::*;".to_owned(), run),
    | "bareMissing" => (String::new(), run),
    | "undeclaredCrate" => (String::new(), format!("nodep::{run}")),
    | "workspaceLive" => (String::new(), format!("helper::{run}")),
    | "workspaceStub" => (String::new(), format!("helper::stub::{run}")),
    | "macroStmtTest" => (define.to_owned(), format!("define!(run_mbt); {run}")),
    | "macroStmtWrapper" => {
      (format!("{define} fn run_mbt(spec: &str) {{ define!(replay_mbt); replay_mbt(spec); }}"), run)
    },
    | "primitiveTrait" => ("trait R { fn run_mbt(_: &str) {} } impl R for u8 {}".to_owned(), format!("u8::{run}")),
    | "typeParamWrapper" => (
      "trait R { fn run_mbt(_: &str); } fn replay_mbt<T: R>(spec: &str) { T::run_mbt(spec); }".to_owned(),
      format!(r#"replay_mbt::<u8>("{spec}");"#),
    ),
    | "stdRenamedCrate" => (
      format!("{define} mod alloc {{ pub(crate) use define; }} use alloc::define as assert;"),
      format!("assert!(run_mbt); {run}"),
    ),
    | "nestedCoreImport" => (
      format!("{define} mod helper {{ pub mod core {{ pub(crate) use super::super::define; }} }} use helper::core::define as assert;"),
      format!("assert!(run_mbt); {run}"),
    ),
    | "nestedSelfImport" => ("use helper::core::{{self}};".to_owned(), format!("core::assert!(true); {run}")),
    | "coreSelfImport" => ("use helper::core::{self};".to_owned(), format!("core::assert!(true); {run}")),
    | "rawMacroRename" => (format!("{define} use define as r#assert;"), format!("assert!(run_mbt); {run}")),
    | "coreAliasMacro" => ("mod helper {} use helper as core;".to_owned(), format!("core::assert!(true); {run}")),
    | "toolchainPath" => (String::new(), format!("std::primitive::u8::{run}")),
    | "toolchainType" => ("use std::string::String;".to_owned(), format!("String::{run}")),
    | "rawBlockConst" => (String::new(), format!("const r#run_mbt: fn(&str) = noop; {run}")),
    | "macroStub" => ("macro_rules! stub { () => { fn run_mbt(_: &str) {} }; } stub!();".to_owned(), run),
    | "externSelfStub" => (format!("extern crate self as me; {stub}"), format!("me::stub::{run}")),
    | "globSelfLive" => ("mod live { pub use support::run_mbt; } use self::live::*;".to_owned(), run),
    | _ => return None,
  };
  Some((format!("{items}\n#[test]\nfn replay() {{ {body} }}"), Context::Quint))
}

/// Shapes that reach a runner name through `crate::` or `use super::*` in a crate laid out as
/// `src/lib.rs` with a `support` module that reaches the runner of another crate, a `stubs`
/// module that does not, and the test module `test` (#1825).
fn crate_source(route: &str, same: bool) -> Option<[(&'static str, String); 4]> {
  let spec = if same { "trace.qnt" } else { "other.qnt" };
  let run = format!(r#"run_mbt("{spec}");"#);
  let named = |module: &str| {
    format!(r#"quint_connect::runner::run_test(driver, crate::{module}::named_mbt_config("{spec}", "run", "s"));"#)
  };
  let entry = format!(r#"#[path = "real"] mod m {{ pub mod support; #[test] fn replay() {{ support::{run} }} }}"#);
  let (root, items, body) = match route {
    | "crateDeepCall" => ("", "", format!("crate::stubs::{run}")),
    | "crateDeepImport" => ("", "use crate::stubs::run_mbt;", run),
    | "crateDeepWrapper" => ("", "fn run_mbt(spec: &str) { crate::stubs::run_test(spec); }", run),
    | "crateAliasStub" => ("", "use crate::stubs as s;", format!("s::{run}")),
    | "crateConfigStub" => ("", "", named("stubs")),
    | "superGlobStub" => ("fn run_mbt(_: &str) {}", "use super::*;", run),
    | "crateRenamedExtern" => ("", "", format!("crate::stubs::renamed::{run}")),
    | "inlinePathModule" => (r#"#[path = "real"] mod m { pub mod support; }"#, "", format!("crate::m::support::{run}")),
    | "inlinePathMacro" => (r#"#[path = "real"] mod m {}"#, "", format!("assert!(true); crate::support::{run}")),
    | "fileInnerPath" => ("mod m;", "", format!("crate::m::stubbed::{run}")),
    | "inlineInnerPath" => (r#"mod n { #![path = "real"] pub mod support; }"#, "", format!("crate::n::support::{run}")),
    | "inlineNestedPath" => {
      (r#"mod q { #[path = "m/stubbed.rs"] pub mod support; }"#, "", format!("crate::q::support::{run}"))
    },
    | "cfgAttrPath" => {
      (r#"#[cfg_attr(all(), path = "m/stubbed.rs")] mod support2;"#, "", format!("crate::support2::{run}"))
    },
    | "inlinePathEntry" => ("", "", String::new()),
    | "crateUnreadableMacro" => {
      (r#"#[cfg_attr(all(), path = "defs.rs")] mod defs;"#, "", format!("assert!(true); crate::support::{run}"))
    },
    | "crateMacroArgument" => ("", "", format!("crate::stubs::argument::{run}")),
    | "crateMacroStmt" => ("", "", format!("crate::stubs::hidden::{run}")),
    | "crateStringify" => ("", "", format!("crate::stubs::quoted::{run}")),
    | "crateAliasLive" => ("", "use crate::support as s;", format!("s::{run}")),
    | "crateDeadClosure" => ("", "", format!(r#"crate::stubs::replay_mbt("{spec}");"#)),
    | "crateDeepLive" => ("", "", format!("crate::support::{run}")),
    | "crateImportLive" => ("", "use crate::support::run_mbt;", run),
    | "crateConfigLive" => ("", "", named("support")),
    | "superGlobLive" => ("use support::run_mbt;", "use super::*;", run),
    | _ => return None,
  };
  let config = "Config<TestConfig> { Config { test_name: run.to_string(), gen_config: TestConfig";
  Some([
    ("lib.rs", format!("mod stubs; mod support; mod test; {root}")),
    (
      "support.rs",
      format!(
        "use quint_connect::runner::{{run_test, Config, TestConfig}};
        pub fn run_mbt(spec: &str) {{ if let Err(err) = replay(spec) {{ panic!(\"{{err}}\"); }} }}
        fn replay(spec: &str) -> Result {{ run_test(spec) }}
        pub fn named_mbt_config(spec: &str, run: &str, _: &str) -> {config} {{ spec: spec.to_string() }} }} }}"
      ),
    ),
    (
      "stubs.rs",
      format!(
        r#"pub fn run_mbt(_: &str) {{}} pub fn run_test(_: &str) {{}}
        pub fn replay_mbt(spec: &str) {{ let _play = || quint_connect::runner::run_test(spec); }}
        pub mod renamed {{ use quint_connect::runner::noop as run_test; pub fn run_mbt(spec: &str) {{ run_test(spec); }} }}
        macro_rules! hide {{ () => {{ fn run_test(_: &str) {{}} }}; }}
        pub mod hidden {{ use quint_connect::runner::run_test; pub fn run_mbt(spec: &str) {{ hide!(); run_test(spec); }} }}
        pub mod argument {{ use quint_connect::runner::run_test;
          pub fn run_mbt(spec: &str) {{ assert!({{ fn run_test(_: &str) {{}} run_test(spec); true }}); }} }}
        pub mod quoted {{ pub fn run_mbt(spec: &str) {{ let _ = stringify!(quint_connect::runner::run_test(spec)); }} }}
        pub fn named_mbt_config(_: &str, run: &str, _: &str) -> {config} {{ spec: "other.qnt".to_string() }} }} }}"#
      ),
    ),
    (
      "test.rs",
      if route == "inlinePathEntry" {
        // The test itself sits in the inline `#[path]` module, whose `support` rustc reads from
        // `src/test/real/`, not the `src/test/m/support.rs` that reaches the runner (#1825).
        entry
      } else {
        format!("{items}\n#[test]\nfn replay() {{ {body} }}")
      },
    ),
  ])
}

fn source(route: &str, same: bool) -> (String, Context) {
  if let Some(found) = forward_source(route, same) {
    return found;
  }
  if route == "superStub" {
    // `super::` from the test's module names its parent, whose stub the test module does not see
    // (#1825).
    let spec = if same { "trace.qnt" } else { "other.qnt" };
    let code =
      format!(r#"fn run_mbt(_: &str) {{}} mod tests {{ #[test] fn replay() {{ super::run_mbt("{spec}"); }} }}"#);
    return (code, Context::Quint);
  }
  if let Some(found) = macro_scope_source(route, same) {
    return found;
  }
  if let Some(found) = reach_source(route, same) {
    return found;
  }
  let array = r#"const DATA: [&str; 1] = [include_str!("trace.json")];"#;
  let spec = r#"const SPEC: &str = "trace.qnt";"#;
  let (items, body, mode) = match route {
    | "constant" => (array, "for row in DATA { check(row); }", Context::Fixture),
    | "static" => (
      r#"static DATA: [&str; 1] = [include_str!("trace.json")]; fn load() { check(DATA[0]); }"#,
      "load();",
      Context::Fixture,
    ),
    | "local" => ("", r#"const DATA: &str = include_str!("trace.json"); check(DATA);"#, Context::Fixture),
    | "fixtureHelper" => {
      (r#"const DATA: &str = include_str!("trace.json"); fn load() { decode(DATA); }"#, "load();", Context::Fixture)
    },
    | "localCall" => ("", r#"fn load() { check(include_str!("trace.json")); } load();"#, Context::Fixture),
    | "paramCall" => (
      r#"fn load() { check(include_str!("trace.json")); } fn invoke(load: fn()) { load(); }"#,
      "invoke(other);",
      Context::Fixture,
    ),
    | "closureCall" | "nestedCall" => {
      let body = match route {
        | "closureCall" => "let load = || (); load();",
        | _ => "fn load() {} load();",
      };
      (r#"fn load() { check(include_str!("trace.json")); }"#, body, Context::Fixture)
    },
    | "declared" => {
      (array, r#"const A: &str = DATA[0]; { const DATA: [&str; 1] = [""]; check(A); }"#, Context::Fixture)
    },
    | "hidden" => (
      "",
      r#"const DATA: &str = ""; const A: &str = DATA; { const DATA: &str = include_str!("trace.json"); check(A); }"#,
      Context::Fixture,
    ),
    | "helper" => (r#"fn load() { check(include_bytes!("trace.json")); }"#, "load();", Context::Fixture),
    | "direct" => ("", r#"check(include_str!("trace.json",));"#, Context::Fixture),
    | "includeUnshadowed" => ("", r#"check(include_str!("trace.json"));"#, Context::Fixture),
    | "includeShadowed" => (
      r#"macro_rules! include_str { ($e:expr) => { "" }; }"#,
      r#"check(include_str!("trace.json"));"#,
      Context::Fixture,
    ),
    | "includeImport" => ("use support::include_str;", r#"check(include_str!("trace.json"));"#, Context::Fixture),
    | "unused" => (array, "check(0);", Context::Fixture),
    | "ambiguous" => (
      r#"mod a { const DATA: &str = include_str!("trace.json"); } mod b { const DATA: &str = ""; }"#,
      "check(DATA);",
      Context::Fixture,
    ),
    | "sibling" => (
      r#"mod other { const DATA: &str = include_str!("trace.json"); }"#,
      "let DATA = 0; check(DATA);",
      Context::Fixture,
    ),
    | "stringify" => (array, "check(stringify!(DATA));", Context::Fixture),
    | "text" => (array, r#"check("DATA"); /* DATA */"#, Context::Fixture),
    | "runner" => ("", r#"run_mbt("trace.qnt");"#, Context::Quint),
    | "named" => ("", r#"run_test(driver, named_mbt_config("trace.qnt", "run", "seed"));"#, Context::Quint),
    | "argument" => (spec, "assert_rejects_mutants::<Driver<Vec<u8>>>(SPEC);", Context::Quint),
    | "outside" => (spec, r#"check(SPEC); run_mbt("other.qnt");"#, Context::Quint),
    | _ => return runner_source(route, same),
  };
  let code = format!("{items}\n#[test]\nfn replay() {{ {body} }}");
  (if same { code } else { code.replace("trace.", "other.") }, mode)
}

fn observe(root: &Path, state: &Value) -> bool {
  let route = state["route"].as_str().unwrap();
  let role = if route.ends_with("Path")
    || route.ends_with("Source")
    || matches!(route, "mutant" | "unrelated" | "callback" | "returned")
  {
    "negative"
  } else {
    "positive"
  };
  let same = state["same"].as_bool().unwrap();
  let (source, context) = if let Some(files) = crate_source(route, same) {
    fs::create_dir_all(root.join("tools/src")).unwrap();
    for (name, code) in files {
      fs::write(root.join("tools/src").join(name), code).unwrap();
    }
    ("tools/src/test.rs", Context::Quint)
  } else {
    let (code, context) = source(route, same);
    let code = if NO_PRELUDE.contains(&route) { code } else { format!("{PRELUDE}\n{code}") };
    fs::write(root.join("tools/test.rs"), code).unwrap();
    ("tools/test.rs", context)
  };
  let mode = if context == Context::Fixture { "fixture" } else { "quint-connect" };
  let entry = json!({"role":role, "source":source, "spec":"tools/trace.qnt", "test":"replay",
    "manifest":"tools/Cargo.toml", "mode":mode, "fixture":"tools/trace.json"});
  fs::write(root.join("entry.json"), entry.to_string()).unwrap();
  let result = xtask_cli().arg("trace-read").arg(root).arg("entry.json").output().unwrap();
  let error = String::from_utf8(result.stderr).unwrap();
  let expected = if mode == "fixture" { "fixture `tools/trace.json`" } else { "Quint trace from `tools/trace.qnt`" };
  let rejection = format!("entry.json: `replay` does not read {expected}");
  match result.status.code() {
    | Some(0) => true,
    | Some(1) if error.lines().next() == Some(rejection.as_str()) => false,
    | status => panic!("unexpected trace-read status {status:?}: {error}"),
  }
}

const MANIFEST: &str = r#"[package]
name = "tools"
[dependencies]
support = "1"
helper = { path = "helper" }
[dev-dependencies]
quint-connect = "0.1"
"#;
const HELPER_MANIFEST: &str = "[package]\nname = \"helper\"\n[dependencies]\nquint-connect = \"0.1\"\n";
const HELPER: &str = "pub fn run_mbt(spec: &str) { quint_connect::runner::run_mbt(spec); }
pub mod stub { pub fn run_mbt(_: &str) {} }";

/// The runner names every one-file shape imports from `support` through a glob, which the file's
/// own items and imports shadow (#1825).
const PRELUDE: &str = "mod prelude { pub use support::{run_mbt, run_mbt_with_step, run_test, replay_mbt,
  assert_rejects_mutants, assert_rejects_mutants_at, assert_rejects_mutants_at_with_start,
  assert_rejects_mutants_with_start, assert_rejects_run_mutants, named_mbt_config}; pub use quint_connect::runner; }
use self::prelude::*;";

/// Shapes that test a module-level glob or a missing name, which the prelude glob would change.
const NO_PRELUDE: [&str; 6] =
  ["globSelfStub", "globSelfLive", "globRenameExtern", "missingGlob", "macroStub", "bareMissing"];

fn replay(traces: &str) -> Result<(), String> {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  fs::create_dir(root.join("tools")).unwrap();
  for file in ["trace.json", "trace.qnt", "other.json", "other.qnt"] {
    fs::write(root.join("tools").join(file), "").unwrap();
  }
  // `support` and `quint_connect` are crates outside the workspace; `helper` is a workspace crate
  // whose `run_mbt` reaches quint_connect's and whose `stub::run_mbt` does not (#1825).
  fs::write(root.join("tools/Cargo.toml"), MANIFEST).unwrap();
  fs::create_dir_all(root.join("tools/helper/src")).unwrap();
  fs::write(root.join("tools/helper/Cargo.toml"), HELPER_MANIFEST).unwrap();
  fs::write(root.join("tools/helper/src/lib.rs"), HELPER).unwrap();
  // Under `#[path = "real"] mod m { pub mod support; }` rustc reads `src/real/support.rs`, a stub;
  // `src/m/support.rs` reaches the runner (#1825).
  // `src/m.rs` starts with `#![path = "x"]`, so rustc reads its `stubbed` beside it, not the
  // `src/m/stubbed.rs` that reaches the runner (#1825).
  let live = "pub fn run_mbt(spec: &str) { quint_connect::runner::run_mbt(spec); }";
  fs::create_dir_all(root.join("tools/src")).unwrap();
  fs::write(root.join("tools/src/m.rs"), "#![path = \"x\"]\npub mod stubbed;\n").unwrap();
  for (file, code) in [("m/stubbed.rs", live), ("n/support.rs", live), ("support2.rs", live)] {
    fs::create_dir_all(root.join("tools/src").join(file).parent().unwrap()).unwrap();
    fs::write(root.join("tools/src").join(file), code).unwrap();
  }
  for (dir, code) in [
    ("test/m", "pub fn run_mbt(spec: &str) { quint_connect::runner::run_mbt(spec); }"),
    ("m", "pub fn run_mbt(spec: &str) { quint_connect::runner::run_mbt(spec); }"),
    ("real", "pub fn run_mbt(_: &str) {}"),
  ] {
    fs::create_dir_all(root.join("tools/src").join(dir)).unwrap();
    fs::write(root.join("tools/src").join(dir).join("support.rs"), code).unwrap();
  }
  let runs: BTreeMap<String, Vec<Value>> = serde_json::from_str(traces).unwrap();
  let mut failures = Vec::new();
  for (run, states) in runs {
    for (step, state) in states.iter().enumerate() {
      let accepted = observe(root, state);
      if state["accepted"] != accepted {
        failures.push(format!("{run}[{step}] {} accepted={accepted}", state["action"]));
      }
    }
  }
  if failures.is_empty() {
    Ok(())
  } else {
    Err(failures.join("\n"))
  }
}

#[test]
fn trace_read_replay() {
  replay(include_str!("trace_read_traces.json")).unwrap();
}

#[test]
fn rejects_ignored_const() {
  assert_eq!(
    replay(include_str!("trace_read_ignore_const_traces.json")).unwrap_err(),
    r#"fixtureTest[1] "inspect(\"constant\", true)" accepted=true"#
  );
}

#[test]
fn replays_forwarding_runners() {
  replay(include_str!("trace_read_forwards_traces.json")).unwrap();
}

#[test]
fn rejects_forwarding_to_stubs() {
  assert_eq!(
    replay(include_str!("trace_read_forwards_credit_broken_traces.json")).unwrap_err(),
    r#"forwardTest[9] "inspect(\"wrapperToStub\", true)" accepted=false
forwardTest[10] "inspect(\"wrapperSelf\", true)" accepted=false
forwardTest[11] "inspect(\"wrapperCrateSelf\", true)" accepted=false
forwardTest[12] "inspect(\"wrapperCycle\", true)" accepted=false
forwardTest[13] "inspect(\"selfQualifiedStub\", true)" accepted=false
forwardTest[14] "inspect(\"selfQualifiedConst\", true)" accepted=false
forwardTest[15] "inspect(\"crateQualifiedStub\", true)" accepted=false
forwardTest[16] "inspect(\"wrapperNestedFn\", true)" accepted=false
forwardTest[17] "inspect(\"wrapperLetClosure\", true)" accepted=false
forwardTest[18] "inspect(\"wrapperParamShadow\", true)" accepted=false
forwardTest[19] "inspect(\"superStub\", true)" accepted=false
forwardTest[20] "inspect(\"rawStub\", true)" accepted=false
forwardTest[21] "inspect(\"wrapperModStub\", true)" accepted=false
forwardTest[22] "inspect(\"modStubCall\", true)" accepted=false
forwardTest[23] "inspect(\"modStubImport\", true)" accepted=false
forwardTest[24] "inspect(\"assocStub\", true)" accepted=false
forwardTest[25] "inspect(\"crateStub\", true)" accepted=false
forwardTest[36] "inspect(\"globSelfStub\", true)" accepted=false
forwardTest[37] "inspect(\"bodyGlobStub\", true)" accepted=false
forwardTest[38] "inspect(\"wrapperGlobStub\", true)" accepted=false
forwardTest[39] "inspect(\"aliasStub\", true)" accepted=false
forwardTest[40] "inspect(\"qselfStub\", true)" accepted=false
forwardTest[41] "inspect(\"rawRename\", true)" accepted=false
forwardTest[42] "inspect(\"crateDeepCall\", true)" accepted=false
forwardTest[43] "inspect(\"crateDeepImport\", true)" accepted=false
forwardTest[44] "inspect(\"crateDeepWrapper\", true)" accepted=false
forwardTest[45] "inspect(\"crateAliasStub\", true)" accepted=false
forwardTest[46] "inspect(\"crateConfigStub\", true)" accepted=false
forwardTest[47] "inspect(\"superGlobStub\", true)" accepted=false
forwardTest[48] "inspect(\"macroStub\", true)" accepted=false
forwardTest[49] "inspect(\"externSelfStub\", true)" accepted=false
forwardTest[50] "inspect(\"crateDeadClosure\", true)" accepted=false
forwardTest[53] "inspect(\"modRenameExtern\", true)" accepted=false
forwardTest[54] "inspect(\"globRenameExtern\", true)" accepted=false
forwardTest[55] "inspect(\"foreignFn\", true)" accepted=false
forwardTest[56] "inspect(\"missingGlob\", true)" accepted=false
forwardTest[57] "inspect(\"crateRenamedExtern\", true)" accepted=false
unresolvedTest[3] "inspect(\"bareMissing\", true)" accepted=false
unresolvedTest[4] "inspect(\"undeclaredCrate\", true)" accepted=false
unresolvedTest[5] "inspect(\"workspaceStub\", true)" accepted=false
unresolvedTest[6] "inspect(\"macroStmtTest\", true)" accepted=false
unresolvedTest[7] "inspect(\"macroStmtWrapper\", true)" accepted=false
unresolvedTest[8] "inspect(\"crateMacroStmt\", true)" accepted=false
unresolvedTest[9] "inspect(\"primitiveTrait\", true)" accepted=false
unresolvedTest[10] "inspect(\"typeParamWrapper\", true)" accepted=false
unresolvedTest[11] "inspect(\"crateStringify\", true)" accepted=false
unresolvedTest[12] "inspect(\"rawBlockConst\", true)" accepted=false
unresolvedTest[13] "inspect(\"rawMacroRename\", true)" accepted=false
unresolvedTest[14] "inspect(\"crateUnreadableMacro\", true)" accepted=false
unresolvedTest[15] "inspect(\"coreAliasMacro\", true)" accepted=false
unresolvedTest[16] "inspect(\"crateMacroArgument\", true)" accepted=false
unresolvedTest[17] "inspect(\"toolchainPath\", true)" accepted=false
unresolvedTest[18] "inspect(\"toolchainType\", true)" accepted=false
unresolvedTest[19] "inspect(\"stdRenamedCrate\", true)" accepted=false
unresolvedTest[20] "inspect(\"nestedCoreImport\", true)" accepted=false
unresolvedTest[21] "inspect(\"inlinePathModule\", true)" accepted=false
unresolvedTest[22] "inspect(\"inlinePathMacro\", true)" accepted=false
unresolvedTest[23] "inspect(\"inlinePathEntry\", true)" accepted=false
unresolvedTest[24] "inspect(\"coreSelfImport\", true)" accepted=false
unresolvedTest[25] "inspect(\"nestedSelfImport\", true)" accepted=false
unresolvedTest[26] "inspect(\"fileInnerPath\", true)" accepted=false
unresolvedTest[27] "inspect(\"inlineInnerPath\", true)" accepted=false
unresolvedTest[28] "inspect(\"inlineNestedPath\", true)" accepted=false
unresolvedTest[29] "inspect(\"cfgAttrPath\", true)" accepted=false"#
  );
}

#[test]
fn rejects_unused_binding() {
  assert_eq!(
    replay(include_str!("trace_read_accept_unused_traces.json")).unwrap_err(),
    r#"fixtureTest[0] "init" accepted=false
macroTest[0] "init" accepted=false
macroTest[4] "inspect(\"panicUnshadowed\", true)" accepted=false
macroTest[5] "inspect(\"panicStdImport\", true)" accepted=false
macroTest[8] "inspect(\"cfgUnshadowed\", true)" accepted=false
macroTest[10] "inspect(\"includeShadowed\", true)" accepted=false
macroTest[11] "inspect(\"includeImport\", true)" accepted=false
macroTest[13] "inspect(\"panicStdQualified\", true)" accepted=false
macroTest[14] "inspect(\"panicShadowedStd\", true)" accepted=false
macroTest[15] "inspect(\"panicSiblingMacro\", true)" accepted=false
macroTest[16] "inspect(\"panicChildMacro\", true)" accepted=false
macroTest[17] "inspect(\"panicLateMacro\", true)" accepted=false
macroTest[18] "inspect(\"panicBlockExited\", true)" accepted=false
macroTest[20] "inspect(\"cfgSiblingMacro\", true)" accepted=false
macroTest[22] "inspect(\"cfgDisabledPanicModule\", true)" accepted=false
macroTest[24] "inspect(\"cfgDisabledPanicFn\", true)" accepted=false
macroTest[25] "inspect(\"cfgDisabledPanicBlock\", true)" accepted=false
macroTest[27] "inspect(\"cfgDisabledUseModule\", true)" accepted=false
reachTest[0] "init" accepted=false
reachTest[15] "inspect(\"ifFalse\", true)" accepted=false
reachTest[16] "inspect(\"elseOfTrue\", true)" accepted=false
reachTest[17] "inspect(\"whileFalse\", true)" accepted=false
reachTest[18] "inspect(\"cfgAny\", true)" accepted=false
reachTest[19] "inspect(\"cfgNotAll\", true)" accepted=false
reachTest[20] "inspect(\"cfgMacro\", true)" accepted=false
reachTest[21] "inspect(\"cfgHelper\", true)" accepted=false
reachTest[22] "inspect(\"cfgArm\", true)" accepted=false
reachTest[23] "inspect(\"uncalledClosure\", true)" accepted=false
reachTest[24] "inspect(\"statementClosure\", true)" accepted=false
reachTest[25] "inspect(\"fixtureIfFalse\", true)" accepted=false
reachTest[26] "inspect(\"fixtureAfterReturn\", true)" accepted=false
reachTest[27] "inspect(\"fixtureClosure\", true)" accepted=false
reachTest[28] "inspect(\"fixtureCfg\", true)" accepted=false
reachTest[29] "inspect(\"afterReturn\", true)" accepted=false
reachTest[30] "inspect(\"afterPanic\", true)" accepted=false
reachTest[31] "inspect(\"deadHelper\", true)" accepted=false
reachTest[32] "inspect(\"closureHelper\", true)" accepted=false
reachTest[33] "inspect(\"deadRunTest\", true)" accepted=false
reachTest[34] "inspect(\"moduleRunner\", true)" accepted=false
reachTest[35] "inspect(\"moduleRunTest\", true)" accepted=false
reachTest[36] "inspect(\"moduleNamed\", true)" accepted=false
reachTest[37] "inspect(\"renamedRunner\", true)" accepted=false
reachTest[38] "inspect(\"staticRunner\", true)" accepted=false
reachTest[39] "inspect(\"nestedOther\", true)" accepted=false
reachTest[40] "inspect(\"stubRunTest\", true)" accepted=false
reachTest[41] "inspect(\"callbackShadow\", true)" accepted=false
reachTest[44] "inspect(\"closureRebound\", true)" accepted=false
reachTest[45] "inspect(\"cfgTry\", true)" accepted=false
reachTest[52] "inspect(\"wildClosure\", true)" accepted=false
reachTest[53] "inspect(\"parenClosure\", true)" accepted=false
reachTest[57] "inspect(\"deadWrapper\", true)" accepted=false
specTest[0] "init" accepted=false
specTest[28] "inspect(\"unusedNamed\", true)" accepted=false
specTest[29] "inspect(\"shadowSpec\", true)" accepted=false
specTest[30] "inspect(\"loopShadow\", true)" accepted=false
specTest[31] "inspect(\"tupleShadow\", true)" accepted=false
specTest[32] "inspect(\"closureShadow\", true)" accepted=false
specTest[36] "inspect(\"tuplePath\", true)" accepted=false
specTest[37] "inspect(\"elsePath\", true)" accepted=false
specTest[38] "inspect(\"structPath\", true)" accepted=false
specTest[39] "inspect(\"tupleSource\", true)" accepted=false
specTest[40] "inspect(\"elseSource\", true)" accepted=false
specTest[41] "inspect(\"structSource\", true)" accepted=false
specTest[50] "inspect(\"localBuild\", true)" accepted=false
specTest[51] "inspect(\"maskedSource\", true)" accepted=false
specTest[52] "inspect(\"maskedPath\", true)" accepted=false
specTest[53] "inspect(\"closureCall\", true)" accepted=false
specTest[54] "inspect(\"nestedCall\", true)" accepted=false
specTest[55] "inspect(\"paramCall\", true)" accepted=false
specTest[56] "inspect(\"hidden\", true)" accepted=false"#
  );
}
