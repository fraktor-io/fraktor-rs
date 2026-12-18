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

fn source(route: &str, same: bool) -> (String, Context) {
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
fn rejects_unused_binding() {
  assert_eq!(
    replay(include_str!("trace_read_accept_unused_traces.json")).unwrap_err(),
    r#"fixtureTest[0] "init" accepted=false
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
