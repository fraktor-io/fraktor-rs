// SPDX-License-Identifier: Apache-2.0
use std::{
  ffi::OsStr,
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde::Deserialize;
use serde_json::{Value, json};

const SOURCE: &str = "crates/demo/src/lib.rs";
const RULE: &str = "function-complexity";
const LEDGER: &str = "tools/syn-check/rules.json";
const OVERRIDE: &str = "policy.json";
const PRODUCTION_LEDGER: &str = include_str!("../rules.json");
// A checkout raising the limit and adding a key the built-in schema rejects (#1873).
const CANDIDATE_LEDGER: &str = r#"{"function-complexity": {"cyclomatic": {"limit": 50, "severity": "error"},
  "cognitive": {"limit": 50, "severity": "error"}}, "unknown-rule": {"severity": "error"}}"#;

struct Sandbox(PathBuf);

impl Sandbox {
  fn new() -> Self {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let index = NEXT.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("syn-check-policy-{}-{index}", std::process::id()));
    fs::create_dir(&path).unwrap();
    let sandbox = Self(path);
    sandbox.write("tools/syn-check/cohesion.lock", "");
    sandbox
  }

  fn write(&self, relative: &str, text: &str) {
    let file = self.0.join(relative);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(file, text).unwrap();
  }

  fn scan(&self, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_syn-check")).current_dir(&self.0).args(args).output().unwrap()
  }
}

impl Drop for Sandbox {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).expect("remove complexity fixture");
  }
}

fn source(cyclomatic: usize, cognitive: usize) -> String {
  let branches = (cyclomatic - 1).min(cognitive);
  let elses = cognitive - branches;
  let body = format!(
    "{}{}{}",
    "if flag {} else {}\n".repeat(elses),
    "if flag {}\n".repeat(branches - elses),
    "value?;\n".repeat(cyclomatic - 1 - branches)
  );
  format!(
    "struct Worker;\nimpl Worker {{\nfn sample(flag: bool, value: Option<u8>) -> Option<u8> {{\n{body}value\n}}\n}}\n"
  )
}

fn report(output: &Output) -> Value {
  serde_json::from_slice(&output.stdout)
    .unwrap_or_else(|error| panic!("{error}: {}", String::from_utf8_lossy(&output.stderr)))
}

#[test]
fn default_warnings_repeat_and_the_same_findings_fail_under_the_error_policy() {
  let sandbox = Sandbox::new();
  sandbox.write(SOURCE, &source(16, 16));
  sandbox.write("crates/demo/src/route.rs", &format!("fn route(flag: bool) {{ {} }}", "if flag {} ".repeat(15)));
  let first = sandbox.scan(&["crates"]);
  let second = sandbox.scan(&["crates"]);
  assert_eq!(first.status.code(), Some(0));
  assert_eq!(second.status.code(), Some(0));
  let warnings = report(&first)["warnings"].clone();
  assert_eq!(report(&second)["warnings"], warnings);
  assert_eq!(warnings.as_array().unwrap().len(), 3);
  assert_eq!(warnings[0]["path"], SOURCE);
  assert_eq!(warnings[0]["line"], 3);
  assert_eq!(warnings[0]["message"], "Worker::sample cyclomatic 16, limit 15");
  assert_eq!(warnings[1]["message"], "Worker::sample cognitive 16, limit 15");
  assert_eq!(warnings[2]["path"], "crates/demo/src/route.rs");
  assert_eq!(warnings[2]["message"], "route cyclomatic 16, limit 15");
  assert!(!warnings[0]["help"].as_str().unwrap().is_empty());
  let text = sandbox.scan(&["--format", "text", "crates"]);
  assert!(String::from_utf8_lossy(&text.stdout).contains("warning[function-complexity]: Worker::sample"));

  sandbox.write(OVERRIDE, &PRODUCTION_LEDGER.replace("\"warn\"", "\"error\""));
  let changed = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
  assert_eq!(changed.status.code(), Some(1));
  assert_eq!(report(&changed)["violations"], warnings);
  let text = sandbox.scan(&["--ledger", OVERRIDE, "--format", "text", "crates"]);
  assert!(String::from_utf8_lossy(&text.stdout).contains("error[function-complexity]: Worker::sample"));
}

#[test]
fn optional_type_file_name_key_is_accepted_and_unknown_keys_fail() {
  let sandbox = Sandbox::new();
  sandbox.write(SOURCE, &source(16, 16));
  let without = sandbox.scan(&["crates"]);
  assert_eq!(without.status.code(), Some(0));
  let expected = report(&without)["warnings"].clone();

  let mut ledger: Value = serde_json::from_str(PRODUCTION_LEDGER).unwrap();
  ledger["type-file-name"] = json!({"severity": "warn"});
  sandbox.write(OVERRIDE, &ledger.to_string());
  let accepted = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
  assert_eq!(accepted.status.code(), Some(0), "{}", String::from_utf8_lossy(&accepted.stderr));
  assert_eq!(report(&accepted)["warnings"], expected);

  let mut unknown_top_level = ledger.clone();
  unknown_top_level["unknown-rule"] = json!({"severity": "warn"});
  let mut unknown_nested = ledger.clone();
  unknown_nested["type-file-name"]["extra"] = json!(true);
  let mut invalid_severity = ledger.clone();
  invalid_severity["type-file-name"]["severity"] = json!("ignore");
  for (label, invalid) in [
    ("unknown top-level key", unknown_top_level),
    ("unknown nested key", unknown_nested),
    ("invalid severity", invalid_severity),
  ] {
    sandbox.write(OVERRIDE, &invalid.to_string());
    let output = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
    assert_eq!(output.status.code(), Some(2), "{label}: {invalid}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(OVERRIDE), "{label}: {stderr}");
  }
}

#[test]
fn invalid_or_missing_ledger_and_empty_scan_fail() {
  let sandbox = Sandbox::new();
  sandbox.write(SOURCE, &source(15, 15));
  for text in [
    "{}".to_string(),
    PRODUCTION_LEDGER.replace("\"warn\"", "\"ignore\""),
    PRODUCTION_LEDGER.replace(": 15", ": 0"),
    PRODUCTION_LEDGER.replace("\"limit\": 15", "\"limit\": 15, \"limit\": 16"),
  ] {
    sandbox.write(OVERRIDE, &text);
    let output = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains(OVERRIDE));
  }
  fs::remove_file(sandbox.0.join(OVERRIDE)).unwrap();
  let missing = sandbox.scan(&["--ledger", OVERRIDE, "crates"]);
  assert_eq!(missing.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&missing.stderr).contains(OVERRIDE));
  fs::create_dir(sandbox.0.join("empty")).unwrap();
  let empty = sandbox.scan(&["empty"]);
  assert_eq!(empty.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&empty.stderr).contains("no Rust files discovered"));
}

#[test]
fn the_checkout_rules_json_does_not_change_the_built_in_policy() {
  let sandbox = Sandbox::new();
  sandbox.write(SOURCE, &source(16, 15));
  sandbox.write(LEDGER, CANDIDATE_LEDGER);
  let output = sandbox.scan(&["crates"]);
  assert_eq!(output.status.code(), Some(0), "{}", String::from_utf8_lossy(&output.stderr));
  let warnings = report(&output)["warnings"].clone();
  assert_eq!(warnings[0]["message"], "Worker::sample cyclomatic 16, limit 15", "the built-in limit 15 still warns");
  let refused = sandbox.scan(&["--ledger", LEDGER, "crates"]);
  assert_eq!(refused.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&refused.stderr).contains("--ledger is refused inside a checkout"));
  // The checkout is the one of the scanned paths, as for --cohesion-baseline, wherever the scan starts.
  sandbox.write(OVERRIDE, PRODUCTION_LEDGER);
  let outside = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(std::env::temp_dir())
    .args([OsStr::new("--ledger"), sandbox.0.join(OVERRIDE).as_os_str(), sandbox.0.join("crates").as_os_str()])
    .output()
    .unwrap();
  assert_eq!(outside.status.code(), Some(2), "{}", String::from_utf8_lossy(&outside.stdout));
  assert!(String::from_utf8_lossy(&outside.stderr).contains("--ledger is refused inside a checkout"));
  // A path deeper in the checkout, where a crate's examples or a directory holding crates/ would
  // otherwise look like the top of a checkout, is refused as well.
  sandbox.write("crates/demo/examples/demo.rs", "fn main() {}");
  sandbox.write("vendor/crates/inner/src/lib.rs", "fn inner() {}");
  for path in ["crates/demo/examples", "vendor"] {
    let nested = sandbox.scan(&["--ledger", OVERRIDE, path]);
    assert_eq!(nested.status.code(), Some(2), "{path}: {}", String::from_utf8_lossy(&nested.stdout));
    assert!(String::from_utf8_lossy(&nested.stderr).contains("--ledger is refused inside a checkout"), "{path}");
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Scan {
  event: String,
  cyclomatic: usize,
  cognitive: usize,
  cyclomatic_policy: String,
  cognitive_policy: String,
  source: String,
  cyclomatic_finding: String,
  cognitive_finding: String,
  ledger: String,
  status: i32,
}

#[derive(Deserialize)]
struct State {
  scan: Scan,
}

#[derive(Clone, Copy)]
enum Fault {
  None,
  AdmitSixteen,
  ErrorOnWarning,
  HideStructureFailure,
  HideParseFailure,
  ReadCheckoutLedger,
  AcceptLedgerInsideCheckout,
}

fn observe(sandbox: &Sandbox, scan: &Scan, fault: Fault) -> [Value; 5] {
  let text = source(scan.cyclomatic, scan.cognitive);
  sandbox.write(SOURCE, &text);
  let scores = syn_check::metrics::analyze_source(Path::new(SOURCE), &text);
  let metric = &scores.functions[0];
  sandbox.write(
    "crates/demo/src/other.rs",
    match (scan.source.as_str(), fault) {
      | ("structure", Fault::HideStructureFailure) | ("parse", Fault::HideParseFailure) => "fn low() {}",
      | ("structure", _) => "pub struct First;\npub struct Second;",
      | ("parse", _) => "fn broken( {",
      | _ => "fn low() {}",
    },
  );
  let limit = if matches!(fault, Fault::AdmitSixteen) { 16 } else { 15 };
  let severity = if matches!(fault, Fault::ErrorOnWarning) { "error" } else { &scan.cyclomatic_policy };
  sandbox.write(
    OVERRIDE,
    &json!({"function-complexity": {
      "cyclomatic": {"limit": limit, "severity": severity},
      "cognitive": {"limit": 15, "severity": scan.cognitive_policy}
    }})
    .to_string(),
  );
  let candidate = sandbox.0.join(LEDGER);
  let output = match (scan.ledger.as_str(), fault) {
    | ("override", _) => {
      fs::remove_file(&candidate).ok();
      sandbox.scan(&["--ledger", OVERRIDE, "crates"])
    },
    | ("embedded", Fault::ReadCheckoutLedger) => {
      sandbox.write(OVERRIDE, CANDIDATE_LEDGER.replace(", \"unknown-rule\": {\"severity\": \"error\"}", "").as_str());
      sandbox.scan(&["--ledger", OVERRIDE, "crates"])
    },
    | ("embedded", _) => {
      sandbox.write(LEDGER, CANDIDATE_LEDGER);
      sandbox.scan(&["crates"])
    },
    | ("refused", Fault::AcceptLedgerInsideCheckout) => {
      fs::remove_file(&candidate).ok();
      sandbox.scan(&["--ledger", OVERRIDE, "crates"])
    },
    | ("refused", _) => {
      sandbox.write(LEDGER, CANDIDATE_LEDGER);
      sandbox.scan(&["--ledger", OVERRIDE, "crates"])
    },
    | (other, _) => panic!("unmapped ledger source {other}"),
  };
  let diagnostics = if output.status.code() == Some(2) { json!({}) } else { report(&output) };
  [
    json!(metric.cyclomatic),
    json!(metric.cognitive),
    json!(classification(&diagnostics, "cyclomatic", scan.cyclomatic)),
    json!(classification(&diagnostics, "cognitive", scan.cognitive)),
    json!(output.status.code()),
  ]
}

fn classification(report: &Value, metric: &str, score: usize) -> &'static str {
  let expected = format!("Worker::sample {metric} {score}, limit 15");
  for (collection, grade) in [("warnings", "warn"), ("violations", "error")] {
    for finding in report[collection].as_array().into_iter().flatten() {
      if finding["rule"] == RULE && finding["message"] == expected {
        return grade;
      }
    }
  }
  "within"
}

fn replay(fault: Fault) -> Result<(), Value> {
  let traces: Vec<Vec<State>> = serde_json::from_str(include_str!("complexity_policy_trace.json")).unwrap();
  let [states] = traces.as_slice() else { panic!("the policy fixture must contain one Quint trace") };
  let sandbox = Sandbox::new();
  for (step, State { scan: state }) in states.iter().enumerate() {
    let actual = observe(&sandbox, state, fault);
    let expected = [
      json!(state.cyclomatic),
      json!(state.cognitive),
      json!(state.cyclomatic_finding),
      json!(state.cognitive_finding),
      json!(state.status),
    ];
    let fields = ["cyclomatic score", "cognitive score", "cyclomatic", "cognitive", "status"];
    for ((name, actual), expected) in fields.into_iter().zip(actual).zip(expected) {
      if actual != expected {
        return Err(json!([step, state.event, name, expected, actual]));
      }
    }
  }
  Ok(())
}

#[test]
fn replay_complexity_policy() {
  assert_eq!(replay(Fault::None), Ok(()));
}

#[test]
fn admitting_sixteen_changes_the_first_warning() {
  assert_eq!(replay(Fault::AdmitSixteen), Err(json!([1, "cyclomatic", "cyclomatic", "warn", "within"])));
}

#[test]
fn promoting_warn_early_changes_the_first_warning() {
  assert_eq!(replay(Fault::ErrorOnWarning), Err(json!([1, "cyclomatic", "cyclomatic", "warn", "error"])));
}

#[test]
fn dropping_the_structural_error_changes_the_status() {
  assert_eq!(replay(Fault::HideStructureFailure), Err(json!([7, "structure", "status", 1, 0])));
}

#[test]
fn dropping_the_parse_error_changes_the_status() {
  assert_eq!(replay(Fault::HideParseFailure), Err(json!([8, "parse", "status", 1, 0])));
}

#[test]
fn reading_the_checkout_ledger_changes_the_built_in_warning() {
  assert_eq!(replay(Fault::ReadCheckoutLedger), Err(json!([9, "candidate", "cyclomatic", "warn", "within"])));
}

#[test]
fn accepting_the_ledger_inside_a_checkout_changes_the_status() {
  assert_eq!(replay(Fault::AcceptLedgerInsideCheckout), Err(json!([10, "refused", "cyclomatic", "within", "warn"])));
}
