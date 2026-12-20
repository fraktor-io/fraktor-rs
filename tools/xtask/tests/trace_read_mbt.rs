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
  let wrong = if same { "other.qnt" } else { "trace.qnt" };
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
    | "panicShadowed" => {
      (r#"macro_rules! panic { ($($t:tt)*) => {{}} }"#.to_owned(), format!(r#"panic!("x"); {run}"#), Context::Quint)
    },
    | "panicImport" => ("use support::panic;".to_owned(), format!(r#"panic!("x"); {run}"#), Context::Quint),
    | "panicShadowedBody" => (
      String::new(),
      format!("{} panic!(\"x\"); {run}", r#"macro_rules! panic { ($($t:tt)*) => {{}} }"#),
      Context::Quint,
    ),
    | "panicUnresolved" => (String::new(), format!(r#"support::panic!("x"); {run}"#), Context::Quint),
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
    | "rawConstShadow" => (
      format!(r#"const SPEC: &str = "{spec}";"#),
      format!(r#"const r#SPEC: &str = "{wrong}"; run_mbt(r#SPEC);"#),
      Context::Quint,
    ),
    | "rawRenamedStub" => (
      "fn noop(_: &str) {} use self::noop as r#run_mbt;".to_owned(),
      format!(r#"r#run_mbt("{spec}");"#),
      Context::Quint,
    ),
    | "globSelfStub" => (
      "mod stub { pub fn run_mbt(_: &str) {} } use self::stub::*;".to_owned(),
      run,
      Context::Quint,
    ),
    | "globCrateStub" => (
      "mod stub { pub fn run_mbt(_: &str) {} } use crate::stub::*;".to_owned(),
      run,
      Context::Quint,
    ),
    | "useOrderStub" => (
      "mod stubs { pub fn run_mbt(_: &str) {} } use a::run_mbt; use crate::stubs as a;".to_owned(),
      run,
      Context::Quint,
    ),
    | "useOrderStubReversed" => (
      "mod stubs { pub fn run_mbt(_: &str) {} } use crate::stubs as a; use a::run_mbt;".to_owned(),
      run,
      Context::Quint,
    ),
    | "tupleStructStub" => (
      "struct run_mbt(&'static str);".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperUseOrderStub" => (
      "mod stubs { pub fn replay_mbt(_: &str) {} } fn run_mbt(s: &str) { use a::replay_mbt; use crate::stubs as a; replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperUseOrderStubReversed" => (
      "mod stubs { pub fn replay_mbt(_: &str) {} } fn run_mbt(s: &str) { use crate::stubs as a; use a::replay_mbt; replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "letRunnerModuleCallLive" => (
      "use ::external::runner;".to_owned(),
      format!(r#"let runner = 0; runner::run_mbt("{spec}");"#),
      Context::Quint,
    ),
    | "wrapperSelfRealLocalModLive" => (
      "use ::external::support; fn run_mbt(s: &str) { mod support { pub fn replay_mbt(_: &str) {} } self::support::replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperLocalModSelfReimportLive" => (
      "use ::external::support; fn run_mbt(s: &str) { mod support { pub fn replay_mbt(_: &str) {} } use self::support::replay_mbt; replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperForeignRenameNoGlobLive" => (
      "fn run_mbt(s: &str) { use ::external::support as ext; ext::run_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperSelfGroupStub" => (
      "mod outer { pub mod stubs { pub fn replay_mbt(_: &str) {} } } fn run_mbt(s: &str) { use outer::stubs::{self}; use stubs::replay_mbt; replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperSelfGroupStubReversed" => (
      "mod outer { pub mod stubs { pub fn replay_mbt(_: &str) {} } } fn run_mbt(s: &str) { use stubs::replay_mbt; use outer::stubs::{self}; replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperAliasVsCrateStub" => (
      "mod stub { pub fn replay_mbt(_: &str) {} } fn run_mbt(s: &str) { use ::external::support as stub; use crate::stub::replay_mbt; replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperUseStubGlobStub" => (
      "mod stub { pub fn replay_mbt(_: &str) {} } fn run_mbt(s: &str) { use stub::*; replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperBareLocalModStub" => (
      "use ::external::support; fn run_mbt(s: &str) { mod support { pub fn replay_mbt(_: &str) {} } support::replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperFnRenameStub" => (
      "fn run_mbt(s: &str) { use ::external::noop as replay_mbt; replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperSelfUnderModGlobStub" => (
      "mod stub { pub mod support { pub fn replay_mbt(_: &str) {} } } use stub::*; fn run_mbt(s: &str) { use ::external::support; self::support::replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperCrateUnderModGlobStub" => (
      "mod stub { pub mod support { pub fn replay_mbt(_: &str) {} } } use stub::*; fn run_mbt(s: &str) { use ::external::support; crate::support::replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperSelfUseUnderModGlobStub" => (
      "mod stub { pub mod support { pub fn replay_mbt(_: &str) {} } } use stub::*; fn run_mbt(s: &str) { use ::external::support; use self::support::replay_mbt; replay_mbt(s); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "rawConfigPathLive" => (
      format!(
        r#"const SPEC: &str = "{spec}";
    fn build() -> Config<RunConfig> {{ Config {{ gen_config: RunConfig {{ spec: SPEC.into() }} }} }}"#
      ),
      "let r#config = build(); run_test(driver, r#config);".to_owned(),
      Context::Quint,
    ),
    | "wrapperLaterLetLive" => (
      "fn replay_mbt(spec: &str) { support::run_mbt(spec); } fn run_mbt(spec: &str) { replay_mbt(spec); let replay_mbt = || (); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperLaterModuleLetLive" => (
      "fn run_mbt(spec: &str) { support::run_mbt(spec); let support = 0; }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperClosureParamLive" => (
      "fn run_mbt(spec: &str) { let _ = |support: u8| support; support::run_mbt(spec); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperInBodyUseLive" => (
      "fn run_mbt(spec: &str) { use support::run_test; run_test(spec); }".to_owned(),
      run,
      Context::Quint,
    ),
    | "wrapperSelfQualifiedLive" => (
      "fn replay_mbt(spec: &str) { support::run_mbt(spec); } fn run_mbt(spec: &str, replay_mbt: fn(&str)) { self::replay_mbt(spec); }".to_owned(),
      format!(r#"run_mbt("{spec}", noop);"#),
      Context::Quint,
    ),
    | "explicitGlobLive" => (
      "mod stub { pub fn run_mbt(_: &str) {} } use stub::*; use support::run_mbt;".to_owned(),
      run,
      Context::Quint,
    ),
    | "leadingColonImportLive" => (
      "mod other { pub fn run_mbt(_: &str) {} } use ::other::run_mbt;".to_owned(),
      run,
      Context::Quint,
    ),
    | "leadingColonGlobLive" => (
      "mod other { pub fn run_mbt(_: &str) {} } use ::other::*;".to_owned(),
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
      format!("#[test]\nfn replay() {{ {{ {panic_macro} panic!(\"x\"); {call}; }} }}")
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
      format!("#[cfg(all())]\n{panic_macro}\n#[test]\nfn replay() {{ panic!(\"x\"); {call}; }}")
    },
    | _ => return None,
  };
  Some((
    code,
    if route == "includeSiblingMacro" || route == "cfgDisabledIncludeModule" {
      Context::Fixture
    } else {
      Context::Quint
    },
  ))
}

fn source(route: &str, same: bool) -> (String, Context) {
  if route == "superStub" {
    // `super::` from the test's module names its parent, whose stub the test module does not see
    // (#1825).
    let spec = if same { "trace.qnt" } else { "other.qnt" };
    let code =
      format!(r#"fn run_mbt(_: &str) {{}} mod tests {{ #[test] fn replay() {{ super::run_mbt("{spec}"); }} }}"#);
    return (code, Context::Quint);
  }
  if route == "superGlobStub" {
    let spec = if same { "trace.qnt" } else { "other.qnt" };
    let code = format!(
      r#"mod stub {{ pub fn run_mbt(_: &str) {{}} }} mod tests {{ use super::stub::*; #[test] fn replay() {{ run_mbt("{spec}"); }} }}"#
    );
    return (code, Context::Quint);
  }
  if route == "superSelfAliasDirectStub" {
    let spec = if same { "trace.qnt" } else { "other.qnt" };
    let code = format!(
      r#"fn run_mbt(_: &str) {{}} mod tests {{ use super::{{self as m}}; #[test] fn replay() {{ m::run_mbt("{spec}"); }} }}"#
    );
    return (code, Context::Quint);
  }
  if route == "superSelfAliasReimportStub" {
    let spec = if same { "trace.qnt" } else { "other.qnt" };
    let code = format!(
      r#"fn run_mbt(_: &str) {{}} mod tests {{ use super::{{self as m}}; use m::run_mbt; #[test] fn replay() {{ run_mbt("{spec}"); }} }}"#
    );
    return (code, Context::Quint);
  }
  if route == "nestedModCrateStub" {
    let spec = if same { "trace.qnt" } else { "other.qnt" };
    let code = format!(
      r#"mod stub {{ pub fn run_mbt(_: &str) {{}} }} mod tests {{ #[test] fn replay() {{ crate::stub::run_mbt("{spec}"); }} }}"#
    );
    return (code, Context::Quint);
  }
  if route == "wrapperUseSuperGlobStub" {
    let spec = if same { "trace.qnt" } else { "other.qnt" };
    let code = format!(
      r#"pub fn replay_mbt(_: &str) {{}} mod tests {{ fn run_mbt(s: &str) {{ use super::*; replay_mbt(s); }} #[test] fn replay() {{ run_mbt("{spec}"); }} }}"#
    );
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
    | "rawStaticShadow" => (
      r#"static DATA: &str = include_str!("trace.json");"#,
      r#"static r#DATA: &str = ""; check(r#DATA);"#,
      Context::Fixture,
    ),
    | "rawStaticShadow2" => (
      r#"static DATA: &str = include_str!("trace.json");"#,
      r#"static r#DATA: &str = ""; check(DATA);"#,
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
  let (code, context) = source(route, state["same"].as_bool().unwrap());
  let mode = if context == Context::Fixture { "fixture" } else { "quint-connect" };
  fs::write(root.join("tools/test.rs"), code).unwrap();
  let entry = json!({"role":role, "source":"tools/test.rs", "spec":"tools/trace.qnt", "test":"replay",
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

fn replay(traces: &str) -> Result<(), String> {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  fs::create_dir(root.join("tools")).unwrap();
  for file in ["trace.json", "trace.qnt", "other.json", "other.qnt", "Cargo.toml"] {
    fs::write(root.join("tools").join(file), "").unwrap();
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
    r#"forwardGlobTest[5] "inspect(\"wrapperSelfGroupStub\", true)" accepted=false
forwardGlobTest[6] "inspect(\"wrapperSelfGroupStubReversed\", true)" accepted=false
forwardGlobTest[7] "inspect(\"superSelfAliasDirectStub\", true)" accepted=false
forwardGlobTest[8] "inspect(\"superSelfAliasReimportStub\", true)" accepted=false
forwardGlobTest[9] "inspect(\"nestedModCrateStub\", true)" accepted=false
forwardGlobTest[10] "inspect(\"wrapperAliasVsCrateStub\", true)" accepted=false
forwardGlobTest[11] "inspect(\"wrapperUseStubGlobStub\", true)" accepted=false
forwardGlobTest[12] "inspect(\"wrapperUseSuperGlobStub\", true)" accepted=false
forwardGlobTest[13] "inspect(\"wrapperBareLocalModStub\", true)" accepted=false
forwardGlobTest[14] "inspect(\"wrapperFnRenameStub\", true)" accepted=false
forwardGlobTest[15] "inspect(\"wrapperSelfUnderModGlobStub\", true)" accepted=false
forwardGlobTest[16] "inspect(\"wrapperCrateUnderModGlobStub\", true)" accepted=false
forwardGlobTest[17] "inspect(\"wrapperSelfUseUnderModGlobStub\", true)" accepted=false
forwardTest[9] "inspect(\"wrapperToStub\", true)" accepted=false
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
forwardTest[34] "inspect(\"rawConstShadow\", true)" accepted=false
forwardTest[35] "inspect(\"rawRenamedStub\", true)" accepted=false
forwardTest[36] "inspect(\"globSelfStub\", true)" accepted=false
forwardTest[37] "inspect(\"globCrateStub\", true)" accepted=false
forwardTest[38] "inspect(\"superGlobStub\", true)" accepted=false
forwardTest[39] "inspect(\"useOrderStub\", true)" accepted=false
forwardTest[40] "inspect(\"useOrderStubReversed\", true)" accepted=false
forwardTest[41] "inspect(\"rawStaticShadow\", true)" accepted=false
forwardTest[42] "inspect(\"rawStaticShadow2\", true)" accepted=false
forwardTest[43] "inspect(\"tupleStructStub\", true)" accepted=false
forwardTest[44] "inspect(\"wrapperUseOrderStub\", true)" accepted=false
forwardTest[45] "inspect(\"wrapperUseOrderStubReversed\", true)" accepted=false"#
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
