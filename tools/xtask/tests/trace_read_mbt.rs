// SPDX-License-Identifier: Apache-2.0
//! Each state specifies a Rust source shape, a registered path and the expected CLI verdict.
use std::{collections::BTreeMap, fs, path::Path};

use serde_json::{json, Value};
use trace_read_domain::Context;
use workflow_verify::xtask_cli;

fn runner_source(route: &str, same: bool) -> (String, Context) {
  let spec = if same { "trace.qnt" } else { "other.qnt" };
  let declaration = if route == "nonConst" { "static" } else { "const" };
  let body = match route {
    | "config" | "nonConst" => {
      "let config = TestRunner { gen_config: TestConfig { spec: SPEC.to_string() } }; run_test(driver, config);"
    },
    | "quoted" => r#"run_test(driver, TestRunner { gen_config: TestConfig { spec: "trace.qnt".to_string() } });"#,
    | "returned" => "run_test(driver, build());",
    | "unusedConfig" => {
      "let config = TestRunner { gen_config: TestConfig { spec: SPEC.to_string() } }; run_test(driver, other);"
    },
    | "wrongField" => {
      r#"run_test(driver, TestRunner { gen_config: TestConfig { spec: "other.qnt".to_string(), seed: SPEC.to_string() } });"#
    },
    | "wrongType" => "run_test(driver, TestRunner { gen_config: Other { spec: SPEC.to_string() } });",
    | _ => panic!("unknown config route {route}"),
  };
  let code = format!(
    r#"{declaration} SPEC: &str = "{spec}";
    fn build() -> Config<RunConfig> {{ Config {{ gen_config: RunConfig {{ spec: String::from(SPEC) }} }} }}
    #[test] fn replay() {{ {body} }}"#
  );
  (code, Context::Quint)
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
    | "named" => ("", r#"named_mbt_config("trace.qnt", "run", "seed");"#, Context::Quint),
    | "argument" => (spec, "assert_rejects_mutants::<Driver<Vec<u8>>>(SPEC);", Context::Quint),
    | "outside" => (spec, r#"check(SPEC); run_mbt("other.qnt");"#, Context::Quint),
    | _ => return runner_source(route, same),
  };
  let code = format!("{items}\n#[test]\nfn replay() {{ {body} }}");
  (if same { code } else { code.replace("trace.", "other.") }, mode)
}

fn observe(root: &Path, state: &Value) -> bool {
  let (code, context) = source(state["route"].as_str().unwrap(), state["same"].as_bool().unwrap());
  let mode = if context == Context::Fixture { "fixture" } else { "quint-connect" };
  fs::write(root.join("tools/test.rs"), code).unwrap();
  let entry = json!({"source":"tools/test.rs", "spec":"tools/trace.qnt", "test":"replay",
    "manifest":"tools/Cargo.toml", "mode":mode, "fixture":"tools/trace.json"});
  fs::write(root.join("entry.json"), entry.to_string()).unwrap();
  let result = xtask_cli().arg("trace-read").arg(root).arg("entry.json").output().unwrap();
  let error = String::from_utf8(result.stderr).unwrap();
  let expected = if mode == "fixture" { "fixture `tools/trace.json`" } else { "Quint trace from `tools/trace.qnt`" };
  match result.status.code() {
    | Some(0) => true,
    | Some(1) if error.lines().next() == Some(format!("entry.json: `replay` does not read {expected}").as_str()) => {
      false
    },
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
  for (run, states) in runs {
    for (step, state) in states.iter().enumerate() {
      let accepted = observe(root, state);
      if state["accepted"] != accepted {
        return Err(format!("{run}[{step}] {} accepted={accepted}", state["action"]));
      }
    }
  }
  Ok(())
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
    r#"fixtureTest[0] "init" accepted=false"#
  );
}
