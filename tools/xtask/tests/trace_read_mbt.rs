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
    | "owned" => {
      "let config = TestRunner { gen_config: TestConfig { spec: SPEC.to_owned() } }; run_test(driver, config);"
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
    | _ => {
      let code =
        import_source(route, spec).or_else(|| helper_source(route, spec)).or_else(|| manifest_source(route, spec));
      return (code.unwrap_or_else(|| copy_source(route, spec)), Context::Quint);
    },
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

/// An item under an undecided `cfg` names nothing on the imported route. The module's own `SPEC`
/// names another file, so only the item can name the registered spec (#1435).
fn item_cfg_source(route: &str, spec: &str) -> Option<String> {
  let cfg = match route {
    | "itemCfgConst" | "itemCfgBuilder" => r#"#[cfg(feature = "x")]"#,
    | "itemAllConst" | "itemAllBuilder" => "#[cfg(all())]",
    | _ => return None,
  };
  let (items, body) = if route.ends_with("Const") {
    (
      String::new(),
      format!(
        r#"{cfg} const SPEC: &str = "{spec}";
        let config = Config {{ gen_config: TestConfig {{ spec: SPEC.to_string() }} }};
        run_test(driver, config).unwrap();"#
      ),
    )
  } else {
    (
      format!(
        r#"use other::*; {cfg} fn build() -> Config {{ Config {{ gen_config: TestConfig {{ spec: "{spec}".into() }} }} }}"#
      ),
      "run_test(driver, build()).unwrap();".to_owned(),
    )
  };
  Some(format!(
    r#"use quint_connect::runner::{{run_test, Config, TestConfig}};
    const SPEC: &str = "other.qnt";
    {items}
    #[test] fn replay() {{ {body} }}"#
  ))
}

/// A glob import in a block around the call may hide the module's `SPEC` or the imported
/// `run_test`. A glob in a block that has already closed hides nothing at the call (#1435).
fn glob_source(route: &str, spec: &str) -> Option<String> {
  let import = match route {
    | "globSpec" => "use other_spec::*;",
    | "globRunner" => "use other_runner::*;",
    | "globSibling" => "{ use other_spec::*; }",
    | "macroGlob" => "bring!();",
    | "macroGlobSibling" => "{ bring!(); }",
    | "stdMacroStatement" => r#"assert!(SPEC.ends_with(".qnt"));"#,
    | _ => return None,
  };
  Some(format!(
    r#"use quint_connect::runner::{{run_test, Config, TestConfig}};
    const SPEC: &str = "{spec}";
    mod other_spec {{ pub const SPEC: &str = "other.qnt"; }}
    mod other_runner {{ pub fn run_test<D, C>(_: D, _: C) -> Result<(), ()> {{ Ok(()) }} }}
    macro_rules! bring {{ () => {{ use other_spec::*; }}; }}
    #[test] fn replay() {{
      {import}
      let config = Config {{ gen_config: TestConfig {{ spec: SPEC.to_string() }} }};
      run_test(driver, config).unwrap();
    }}"#
  ))
}

/// A built-in expression macro that a crate item replaces: a `#[macro_use]` module, a parent's
/// `macro_rules!`, or a `#[macro_use] extern crate`. The replacement expands to a glob that hides
/// `SPEC`, so the block is not readable (#1435).
fn builtin_shadow_source(route: &str, spec: &str) -> Option<String> {
  let imports = "use quint_connect::runner::{run_test, Config, TestConfig};";
  let shadow = r#"macro_rules! assert { ($($t:tt)*) => { use crate::other_spec::*; }; }"#;
  let body = format!(
    r#"#[test] fn replay() {{
      assert!(true);
      let config = Config {{ gen_config: TestConfig {{ spec: SPEC.to_string() }} }};
      run_test(driver, config).unwrap();
    }}"#
  );
  let other = r#"mod other_spec { pub const SPEC: &str = "other.qnt"; }"#;
  let code = match route {
    | "macroUseModShadow" => {
      format!("{imports}\nconst SPEC: &str = \"{spec}\";\n{other}\n#[macro_use] mod shadow {{ {shadow} }}\n{body}")
    },
    | "parentMacroShadow" => {
      format!("{other}\n{shadow}\nmod tests {{\n{imports}\nconst SPEC: &str = \"{spec}\";\n{body}\n}}")
    },
    | "macroUseExternCrate" => {
      format!("#[macro_use] extern crate shadow_macros;\n{imports}\nconst SPEC: &str = \"{spec}\";\n{other}\n{body}")
    },
    | "useImportShadow" | "useRenameShadow" => {
      let import = if route == "useImportShadow" { "shadow_macros::assert" } else { "shadow_macros::check as assert" };
      let body = body.replace("assert!(true)", "std::assert!(true)");
      format!("{imports}\nconst SPEC: &str = \"{spec}\";\n{other}\nmod std {{ pub(crate) use {import}; }}\n{body}")
    },
    | _ => return None,
  };
  Some(code)
}

/// A block or a config builder whose statements the imported route cannot read (#1435). Each row
/// fails on its own when its condition is removed: a helper called from a block that a glob or a
/// macro makes opaque, a builder whose body imports a glob, a unit struct that is also a value, and
/// a qualified macro call the scan cannot resolve.
fn opaque_source(route: &str, spec: &str) -> Option<String> {
  let config = "let config = Config { gen_config: TestConfig { spec: SPEC.to_string() } };";
  let run = "run_test(driver, config).unwrap();";
  let body = match route {
    | "helperGlobFollow" => "use other_checks::*; check();".to_owned(),
    | "helperMacroFollow" => "bring_checks!(); check();".to_owned(),
    | "builderGlobBody" => "run_test(driver, build()).unwrap();".to_owned(),
    | "unitStructSpec" => format!(
      r#"struct SPEC;
      impl std::fmt::Display for SPEC {{
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {{ f.write_str("other.qnt") }}
      }}
      {config} {run}"#
    ),
    | "qualifiedMacroCall" => format!("shadow_macros::assert!(true); {config} {run}"),
    | _ => return None,
  };
  Some(format!(
    r#"use quint_connect::runner::{{run_test, Config, TestConfig}};
    const SPEC: &str = "{spec}";
    mod other_spec {{ pub const SPEC: &str = "other.qnt"; }}
    mod other_checks {{ pub fn check() {{}} }}
    macro_rules! bring_checks {{ () => {{ use other_checks::*; }}; }}
    fn check() {{ {config} {run} }}
    fn build() -> Config {{ use other_spec::*; Config {{ gen_config: TestConfig {{ spec: SPEC.to_string() }} }} }}
    #[test] fn replay() {{ {body} }}"#
  ))
}

fn import_source(route: &str, spec: &str) -> Option<String> {
  if let Some(code) = opaque_source(route, spec) {
    return Some(code);
  }
  if let Some(code) = builtin_shadow_source(route, spec) {
    return Some(code);
  }
  if let Some(code) = glob_source(route, spec) {
    return Some(code);
  }
  if let Some(code) = item_cfg_source(route, spec) {
    return Some(code);
  }
  let call = match route {
    | "importedConfig" | "importedForeign" | "importedFakeModule" | "disabledSpec" | "disabledGenerator"
    | "aliasedModule" | "lateAlias" | "activeSpec" | "ambiguousSpec" | "absoluteRunner" | "selfGroupRelative"
    | "selfGroupAbsolute" | "ownedImported" => "run_test(driver, config).unwrap();",
    | "importedErr" => r#"let err = run_test(driver, config).expect_err("mutant survived");"#,
    | "importedHelper" => r#"run_test(driver, build()).expect("replay");"#,
    | "importedDiscarded" => "let _ = run_test(driver, config);",
    | "importedUnchecked" => "run_test(driver, config);",
    | "importedPropagated" => "run_test(driver, config)?;",
    | "importedLocalRunner" => "other::run_test(driver, config).unwrap();",
    | "importedStub" => "use other::run_test; run_test(driver, config).unwrap();",
    | "importedShadow" => "use other::Config; run_test(driver, config).unwrap();",
    | "importedRebound" => "let config = different(); run_test(driver, config).unwrap();",
    | "importedWrongKind" => "run_test(driver, config).unwrap_err();",
    | "importedNested" => "ignore(run_test(driver, config)).unwrap();",
    | "importedAsync" => "let _later = async { run_test(driver, config).unwrap(); };",
    | "importedCfgAttr" => "#[cfg_attr(all(), cfg(any()))] run_test(driver, config).unwrap();",
    | "importedAsyncHelper" => "let _later = deferred();",
    | "importedIgnoredClosure" => "drop(|| run_test(driver, config).unwrap());",
    | "conditionalRebound" => {
      "#[cfg_attr(all(), cfg(all()))] let config = different(); run_test(driver, config).unwrap();"
    },
    | "removedRebound" => "#[cfg(any())] let config = different(); run_test(driver, config).unwrap();",
    | "nestedRebound" => "{ #[cfg(feature = \"x\")] let config = different(); } run_test(driver, config).unwrap();",
    | "disabledArgument" => "sink(#[cfg(any())] run_test(driver, config).unwrap());",
    | "activeArgument" => "sink(#[cfg(all())] run_test(driver, config).unwrap());",
    | "disabledHelper" => "sink(#[cfg(any())] check());",
    | "nestedDisabled" => "sink(#[cfg(any())] (run_test(driver, config).unwrap()));",
    | "earlyReturn" => "if true { return; } run_test(driver, config).unwrap();",
    | "earlyElse" => "if false {} else { return; } run_test(driver, config).unwrap();",
    | "bothReturn" => "if cond { return; } else { return; } run_test(driver, config).unwrap();",
    | "liveAfterIf" => "if false { return; } run_test(driver, config).unwrap();",
    | "nestedReturn" => "if (true) { { return; } } run_test(driver, config).unwrap();",
    | "removedReturn" => "if true { #[cfg(any())] return; } run_test(driver, config).unwrap();",
    | "andRightSkipped" => "if (false) && { run_test(driver, config).unwrap(); true } {}",
    | "andRightRuns" => "if true && { run_test(driver, config).unwrap(); true } {}",
    | "orRightSkipped" => "if (true) || { run_test(driver, config).unwrap(); false } {}",
    | "orRightRuns" => "if false || { run_test(driver, config).unwrap(); true } {}",
    | "falseMatchGuard" => "match () { _ if (false) => run_test(driver, config).unwrap(), _ => () }",
    | "trueMatchGuard" => "match () { _ if true => run_test(driver, config).unwrap(), _ => () }",
    | "matchSkippedArm" => "match false { true => run_test(driver, config).unwrap(), false => () }",
    | "matchLiveArm" => "match true { true => run_test(driver, config).unwrap(), false => () }",
    | "matchSettledArm" => "match true { true => (), _ => run_test(driver, config).unwrap() }",
    | "armCfgAttr" => "match () { #[cfg_attr(all(), cfg(any()))] _ => run_test(driver, config).unwrap(), _ => () }",
    | "armCfgRemovedFirst" => "match true { #[cfg(any())] true => (), _ => run_test(driver, config).unwrap() }",
    | "armWildSettled" => "match () { _ => (), _ => run_test(driver, config).unwrap() }",
    | "armGuardedWild" => "match () { _ if ready() => (), _ => run_test(driver, config).unwrap() }",
    | "armNoneThenWild" => "match ready() { None => (), _ => run_test(driver, config).unwrap() }",
    | "cfgAndSkipped" => "if cfg!(any()) && { run_test(driver, config).unwrap(); true } {}",
    | "cfgAndRuns" => "if cfg!(all()) && { run_test(driver, config).unwrap(); true } {}",
    | "cfgMatchSkipped" => "match cfg!(any()) { true => run_test(driver, config).unwrap(), false => () }",
    | "cfgMatchLive" => "match cfg!(all()) { true => run_test(driver, config).unwrap(), false => () }",
    | "armUnitSettled" => "match () { () => (), _ => run_test(driver, config).unwrap() }",
    | "armTupleSettled" => "match ((), ()) { (_, _) => (), _ => run_test(driver, config).unwrap() }",
    | "armTupleOpen" => "match ((), ready()) { ((), true) => (), _ => run_test(driver, config).unwrap() }",
    | "matchReturnBefore" => "match () { _ => return } run_test(driver, config).unwrap();",
    | "matchReturnSome" => "match ready() { true => return, false => () } run_test(driver, config).unwrap();",
    | "matchOpenArm" => "match false { true => (), _ => run_test(driver, config).unwrap() }",
    | _ => return None,
  };
  let module = match route {
    | "importedFakeModule" => "mod quint_connect { pub mod runner {} }",
    | "aliasedModule" | "absoluteRunner" => "use support as quint_connect;",
    | "selfGroupRelative" | "selfGroupAbsolute" => {
      "mod support { pub mod quint_connect { pub mod runner {
        pub use ::quint_connect::runner::{Config, TestConfig};
        pub fn run_test<D, C>(_: D, _: C) -> Result<(), ()> { Ok(()) }
      } } }
      use self::support::quint_connect::{self};"
    },
    | _ => "",
  };
  let root = match route {
    | "importedForeign" => "support",
    | "absoluteRunner" | "selfGroupAbsolute" => "::quint_connect",
    | _ => "quint_connect",
  };
  let late = if route == "lateAlias" { "use crate::{support as quint_connect};" } else { "" };
  let (import, config, generator) = match route {
    | "importedErr" => ("Config as ReplayConfig", "ReplayConfig", "RunConfig"),
    | "importedHelper" | "andRightSkipped" | "andRightRuns" | "orRightSkipped" | "orRightRuns" | "falseMatchGuard"
    | "trueMatchGuard" | "matchSkippedArm" | "matchLiveArm" | "matchSettledArm" | "matchOpenArm"
    | "selfGroupRelative" | "selfGroupAbsolute" | "ownedImported" => {
      ("Config as RunnerConfig", "RunnerConfig", "TestConfig")
    },
    | "importedWrongKind" => ("Config", "Config", "Other"),
    | _ => ("Config", "Config", "TestConfig"),
  };
  let value = match route {
    | "activeSpec" => r#"Config { gen_config: TestConfig {
      #[cfg(any())] spec: "other.qnt".into(), spec: SPEC.to_string()
    } }"#.to_owned(),
    | "ambiguousSpec" => r#"Config { gen_config: TestConfig {
      #[cfg(feature = "x")] spec: SPEC.into(), #[cfg(not(feature = "x"))] spec: "other.qnt".into()
    } }"#.to_owned(),
    | "disabledSpec" => r#"Config { gen_config: TestConfig {
      #[cfg(any())] spec: SPEC.to_string(), spec: "other.qnt".into()
    } }"#.to_owned(),
    | "disabledGenerator" => r#"Config {
      #[cfg(any())] gen_config: TestConfig { spec: SPEC.to_string() }, gen_config: TestConfig { spec: "other.qnt".into() }
    }"#.to_owned(),
    | "ownedImported" => format!("{config} {{ gen_config: {generator} {{ spec: SPEC.to_owned() }} }}"),
    | _ => format!("{config} {{ gen_config: {generator} {{ spec: SPEC.to_string() }} }}"),
  };
  Some(format!(
    r#"{module}
    use {root}::{{runner::{{run_test, {import}, {generator}}}}};
    {late}
    mod other {{ pub fn run_test<D, C>(_: D, _: C) -> Result<(), ()> {{ Ok(()) }} }}
    const SPEC: &str = "{spec}";
    fn build() -> {config} {{ {value} }}
    fn different() -> Config {{ Config {{ gen_config: TestConfig {{ spec: "other.qnt".into() }} }} }}
    fn check() {{ run_test(driver, build()).unwrap(); }}
    async fn deferred() {{ run_test(driver, build()).unwrap(); }}
    #[test] fn replay() {{
      let config = {value};
      {call}
    }}"#
  ))
}

/// A helper takes the spec as a parameter, and the registered test passes it the spec or another
/// file (#1427).
fn helper_source(route: &str, spec: &str) -> Option<String> {
  let (helper, body) = match route {
    | "helperParam" => (
      "fn check(spec: &str) { run_test(driver, TestRunner { gen_config: TestConfig { spec: spec.into() } }); }",
      "check(SPEC);",
    ),
    | "helperBuilt" => (
      "fn config(spec: &str) -> Config { Config { gen_config: RunConfig { spec: spec.to_string() } } }",
      "run_test(driver, config(SPEC));",
    ),
    | "helperImported" => (
      r#"use quint_connect::runner::{run_test, Config as ReplayConfig, RunConfig};
      fn reject(driver: D, spec: &str, name: &str) {
        let config = ReplayConfig { test_name: name.into(), gen_config: RunConfig { spec: spec.into() } };
        run_test(driver, config).expect_err("mutant survived");
      }"#,
      r#"reject(driver, SPEC, "replay");"#,
    ),
    | "helperDisabledArgument" => (
      r#"use quint_connect::runner::{run_test, Config as ReplayConfig, RunConfig};
      fn reject(driver: D, spec: &str) {
        let config = ReplayConfig { gen_config: RunConfig { spec: spec.into() } };
        run_test(driver, config).expect_err("mutant survived");
      }"#,
      r#"reject(driver, #[cfg(any())] SPEC, "other.qnt");"#,
    ),
    | "helperDisabledParam" => (
      "fn check(#[cfg(any())] pad: &str, spec: &str, name: &str) {
        run_test(driver, TestRunner { gen_config: TestConfig { spec: spec.into() } });
      }",
      r#"check("other.qnt", SPEC);"#,
    ),
    | "helperMutParam" => (
      r#"fn check(mut spec: &str) {
        if flip() { spec = "other.qnt"; }
        run_test(driver, TestRunner { gen_config: TestConfig { spec: spec.into() } });
      }"#,
      "check(SPEC);",
    ),
    | "helperSwapped" => (
      "fn check(spec: &str) { run_test(driver, TestRunner { gen_config: TestConfig { spec: spec.into() } }); }
      #[test] fn sibling() { check(SPEC); }",
      r#"check("other.qnt");"#,
    ),
    | "helperRebound" => (
      r#"fn check(spec: &str) { let spec = "other.qnt"; run_test(driver, TestRunner { gen_config: TestConfig { spec: spec.into() } }); }"#,
      "check(SPEC);",
    ),
    | "helperOtherParam" => (
      "fn check(spec: &str, name: &str) { run_test(driver, TestRunner { gen_config: TestConfig { spec: name.into() } }); }",
      r#"check(SPEC, "other.qnt");"#,
    ),
    | _ => return None,
  };
  Some(format!("const SPEC: &str = \"{spec}\";\n{helper}\n#[test] fn replay() {{ {body} }}"))
}

/// The spec is a path joined to the crate's `CARGO_MANIFEST_DIR`, written in the config or
/// returned by a helper (#1428).
fn manifest_source(route: &str, spec: &str) -> Option<String> {
  let variable = if route == "manifestOtherVariable" { "OUT_DIR" } else { "CARGO_MANIFEST_DIR" };
  let shadow =
    if route == "manifestShadowedEnv" { r#"macro_rules! env { ($e:expr) => { "/elsewhere" } }"# } else { "" };
  let join = format!(r#"Path::new(env!("{variable}")).join("{spec}")"#);
  let (items, body) = match route {
    | "manifestJoin" => (
      String::new(),
      format!("run_test(driver, Config {{ gen_config: RunConfig {{ spec: {join}.to_str().unwrap().into() }} }});"),
    ),
    | "manifestBuilderGlob" => (
      format!(
        r#"mod other {{ pub fn design_spec() -> PathBuf {{ PathBuf::from("other.qnt") }} }}
        fn design_spec() -> PathBuf {{ {join} }}
        fn config() -> Config<RunConfig> {{
          use other::*;
          Config {{ gen_config: RunConfig {{ spec: design_spec().to_str().expect("a UTF-8 spec path").into() }} }}
        }}"#
      ),
      "run_test(driver, config()).unwrap();".to_owned(),
    ),
    | "manifestHelper" | "manifestShadowedEnv" | "manifestOtherVariable" => (
      format!(
        r#"{shadow}
        fn design_spec() -> PathBuf {{ {join} }}
        fn config(spec: &Path) -> Config<RunConfig> {{
          Config {{ gen_config: RunConfig {{ spec: spec.to_str().expect("a UTF-8 spec path").into() }} }}
        }}
        fn play(spec: &Path) {{ run_test(driver, config(spec)).unwrap(); }}"#
      ),
      "play(&design_spec());".to_owned(),
    ),
    | _ => return None,
  };
  Some(format!("{items}\n#[test] fn replay() {{ {body} }}"))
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

fn replay_root() -> tempfile::TempDir {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  fs::create_dir(root.join("tools")).unwrap();
  for file in ["trace.json", "trace.qnt", "other.json", "other.qnt", "Cargo.toml"] {
    fs::write(root.join("tools").join(file), "").unwrap();
  }
  dir
}

fn replay(traces: &str) -> Result<(), String> {
  let dir = replay_root();
  let root = dir.path();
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
fn replays_imported_runners() {
  replay(include_str!("trace_read_imports_traces.json")).unwrap();
}

/// A file of the test's package that mentions `macro_rules` but cannot be parsed may replace every
/// built-in expression macro, so a block that calls one is not readable (#1435).
#[test]
fn rejects_a_package_with_an_unparsable_file() {
  let dir = replay_root();
  let reads = |route: &str| observe(dir.path(), &json!({"route": route, "same": true}));
  assert!(reads("stdMacroStatement"), "trace-read rejected stdMacroStatement in a package it can read");
  fs::write(dir.path().join("tools/broken.rs"), "macro_rules! assert { ($($t:tt)*) => { use crate::other_spec::*; };")
    .unwrap();
  assert!(!reads("stdMacroStatement"), "trace-read credited stdMacroStatement next to tools/broken.rs");
}

#[test]
fn replays_owned_specs() {
  replay(include_str!("trace_read_owned_traces.json")).unwrap();
}

#[test]
fn rejects_owned_other_specs() {
  assert_eq!(
    replay(include_str!("trace_read_owned_credit_other_traces.json")).unwrap_err(),
    r#"ownedTest[2] "inspect(\"owned\", false)" accepted=false
ownedTest[4] "inspect(\"ownedImported\", false)" accepted=false"#
  );
}

#[test]
fn replays_helper_parameters() {
  replay(include_str!("trace_read_helpers_traces.json")).unwrap();
}

#[test]
fn rejects_unearned_helper_parameters() {
  assert_eq!(
    replay(include_str!("trace_read_helpers_credit_broken_traces.json")).unwrap_err(),
    r#"helperTest[7] "inspect(\"helperSwapped\", true)" accepted=false
helperTest[8] "inspect(\"helperRebound\", true)" accepted=false
helperTest[9] "inspect(\"helperOtherParam\", true)" accepted=false
helperTest[10] "inspect(\"helperDisabledArgument\", true)" accepted=false
helperTest[11] "inspect(\"helperDisabledParam\", true)" accepted=false
helperTest[12] "inspect(\"helperMutParam\", true)" accepted=false"#
  );
}

#[test]
fn replays_manifest_paths() {
  replay(include_str!("trace_read_manifest_traces.json")).unwrap();
}

#[test]
fn rejects_unearned_manifest_paths() {
  assert_eq!(
    replay(include_str!("trace_read_manifest_credit_broken_traces.json")).unwrap_err(),
    r#"manifestTest[5] "inspect(\"manifestShadowedEnv\", true)" accepted=false
manifestTest[6] "inspect(\"manifestOtherVariable\", true)" accepted=false
manifestTest[7] "inspect(\"manifestBuilderGlob\", true)" accepted=false"#
  );
}

#[test]
fn imported_runner_scope_and_reachability() {
  let dir = replay_root();
  let reads = |route: &str| observe(dir.path(), &json!({"route": route, "same": true}));
  for (broken, live) in [
    ("disabledSpec", "activeSpec"),
    ("ambiguousSpec", "importedConfig"),
    ("conditionalRebound", "removedRebound"),
    ("importedRebound", "nestedRebound"),
    ("disabledArgument", "activeArgument"),
    ("nestedDisabled", "activeArgument"),
    ("aliasedModule", "absoluteRunner"),
    ("lateAlias", "importedConfig"),
    ("earlyReturn", "liveAfterIf"),
    ("nestedReturn", "removedReturn"),
    ("andRightSkipped", "andRightRuns"),
    ("orRightSkipped", "orRightRuns"),
    ("falseMatchGuard", "trueMatchGuard"),
    ("matchSkippedArm", "matchLiveArm"),
    ("matchSettledArm", "matchOpenArm"),
    ("armCfgAttr", "armCfgRemovedFirst"),
    ("armWildSettled", "armGuardedWild"),
    ("armWildSettled", "armNoneThenWild"),
    ("cfgAndSkipped", "cfgAndRuns"),
    ("cfgMatchSkipped", "cfgMatchLive"),
    ("itemCfgConst", "itemAllConst"),
    ("itemCfgBuilder", "itemAllBuilder"),
    ("armUnitSettled", "armTupleOpen"),
    ("armTupleSettled", "armTupleOpen"),
    ("matchReturnBefore", "matchReturnSome"),
    ("globSpec", "globSibling"),
    ("globRunner", "importedConfig"),
    ("macroGlob", "macroGlobSibling"),
    ("macroGlob", "stdMacroStatement"),
    ("macroUseModShadow", "stdMacroStatement"),
    ("parentMacroShadow", "stdMacroStatement"),
    ("macroUseExternCrate", "stdMacroStatement"),
    ("useImportShadow", "stdMacroStatement"),
    ("useRenameShadow", "stdMacroStatement"),
    ("helperGlobFollow", "stdMacroStatement"),
    ("helperMacroFollow", "stdMacroStatement"),
    ("builderGlobBody", "stdMacroStatement"),
    ("unitStructSpec", "stdMacroStatement"),
    ("qualifiedMacroCall", "stdMacroStatement"),
    ("selfGroupRelative", "selfGroupAbsolute"),
  ] {
    assert!(!reads(broken), "trace-read credited {broken}");
    assert!(reads(live), "trace-read rejected {live}");
  }
}

#[test]
fn rejects_unearned_imports() {
  assert_eq!(
    replay(include_str!("trace_read_imports_credit_broken_traces.json")).unwrap_err(),
    r#"armTest[1] "inspect(\"armCfgAttr\", true)" accepted=false
armTest[3] "inspect(\"armWildSettled\", true)" accepted=false
armTest[6] "inspect(\"cfgAndSkipped\", true)" accepted=false
armTest[9] "inspect(\"itemCfgConst\", true)" accepted=false
armTest[11] "inspect(\"itemCfgBuilder\", true)" accepted=false
armTest[13] "inspect(\"armUnitSettled\", true)" accepted=false
armTest[14] "inspect(\"armTupleSettled\", true)" accepted=false
armTest[16] "inspect(\"matchReturnBefore\", true)" accepted=false
armTest[18] "inspect(\"globSpec\", true)" accepted=false
armTest[19] "inspect(\"globRunner\", true)" accepted=false
armTest[22] "inspect(\"macroGlob\", true)" accepted=false
armTest[23] "inspect(\"macroUseModShadow\", true)" accepted=false
armTest[24] "inspect(\"parentMacroShadow\", true)" accepted=false
armTest[25] "inspect(\"macroUseExternCrate\", true)" accepted=false
armTest[26] "inspect(\"helperGlobFollow\", true)" accepted=false
armTest[27] "inspect(\"helperMacroFollow\", true)" accepted=false
armTest[28] "inspect(\"builderGlobBody\", true)" accepted=false
armTest[29] "inspect(\"unitStructSpec\", true)" accepted=false
armTest[30] "inspect(\"qualifiedMacroCall\", true)" accepted=false
armTest[31] "inspect(\"useImportShadow\", true)" accepted=false
armTest[32] "inspect(\"useRenameShadow\", true)" accepted=false
armTest[34] "inspect(\"cfgMatchSkipped\", true)" accepted=false
importTest[5] "inspect(\"importedDiscarded\", true)" accepted=false
importTest[6] "inspect(\"importedUnchecked\", true)" accepted=false
importTest[7] "inspect(\"importedPropagated\", true)" accepted=false
importTest[8] "inspect(\"importedLocalRunner\", true)" accepted=false
importTest[9] "inspect(\"importedForeign\", true)" accepted=false
importTest[12] "inspect(\"importedShadow\", true)" accepted=false
importTest[13] "inspect(\"importedStub\", true)" accepted=false
importTest[14] "inspect(\"importedRebound\", true)" accepted=false
importTest[15] "inspect(\"importedWrongKind\", true)" accepted=false
importTest[16] "inspect(\"importedNested\", true)" accepted=false
importTest[17] "inspect(\"importedFakeModule\", true)" accepted=false
importTest[18] "inspect(\"importedAsync\", true)" accepted=false
importTest[19] "inspect(\"importedCfgAttr\", true)" accepted=false
importTest[20] "inspect(\"importedAsyncHelper\", true)" accepted=false
importTest[21] "inspect(\"importedIgnoredClosure\", true)" accepted=false
importTest[22] "inspect(\"disabledSpec\", true)" accepted=false
importTest[23] "inspect(\"disabledGenerator\", true)" accepted=false
importTest[24] "inspect(\"conditionalRebound\", true)" accepted=false
importTest[25] "inspect(\"disabledArgument\", true)" accepted=false
importTest[27] "inspect(\"aliasedModule\", true)" accepted=false
importTest[28] "inspect(\"earlyReturn\", true)" accepted=false
importTest[29] "inspect(\"earlyElse\", true)" accepted=false
importTest[30] "inspect(\"bothReturn\", true)" accepted=false
importTest[36] "inspect(\"disabledHelper\", true)" accepted=false
importTest[38] "inspect(\"andRightSkipped\", true)" accepted=false
importTest[40] "inspect(\"orRightSkipped\", true)" accepted=false
importTest[42] "inspect(\"falseMatchGuard\", true)" accepted=false
importTest[44] "inspect(\"matchSkippedArm\", true)" accepted=false
importTest[46] "inspect(\"matchSettledArm\", true)" accepted=false
importTest[48] "inspect(\"selfGroupRelative\", true)" accepted=false"#
  );
}

#[test]
fn rejects_ignored_const() {
  assert_eq!(
    replay(include_str!("trace_read_ignore_const_traces.json")).unwrap_err(),
    r#"fixtureTest[1] "inspect(\"constant\", true)" accepted=true"#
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
