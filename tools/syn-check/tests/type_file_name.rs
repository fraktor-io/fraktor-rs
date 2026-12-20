// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  process::{Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::{Value, json};
use syn_check::rule_ids;

const RULE: &str = "type-file-name";

fn rules_config(severity: &str) -> String {
  let mut config: Value = serde_json::from_str(include_str!("../rules.json")).unwrap();
  config["type-file-name"]["severity"] = json!(severity);
  config.to_string()
}

fn check_with_severity(path: &str, source: &str, format: &str, rules: &str, severity: &str) -> Output {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root =
    env::temp_dir().join(format!("type-file-name-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir(&root).unwrap();
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join("policy.json"), rules_config(severity)).unwrap();
  fs::write(root.join("tools/syn-check/cohesion.lock"), "").unwrap();
  assert!(std::path::Path::new(path).components().all(|part| matches!(part, std::path::Component::Normal(_))));
  let file = root.join("crates/pkg/src").join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, source).unwrap();
  let mut command = Command::new(env!("CARGO_BIN_EXE_syn-check"));
  command.current_dir(&root).args(["--ledger", "policy.json", "--format", format]);
  if !rules.is_empty() {
    command.args(["--rules", rules]);
  }
  let output = command.arg("crates/pkg").output().unwrap();
  fs::remove_dir_all(root).unwrap();
  output
}

fn check(path: &str, source: &str, format: &str, rules: &str) -> Output {
  check_with_severity(path, source, format, rules, "warn")
}

#[test]
fn name_rule_is_enabled_by_default_as_warning() {
  let source = "/// Journal interface.\npub trait JournalPort {}";
  let output = check("journal/port.rs", source, "json", "");
  assert_eq!(output.status.code(), Some(0), "{output:?}");
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  let registered = rule_ids();
  let defaults: Vec<_> = registered.iter().filter_map(|(id, enabled)| enabled.then_some(*id)).collect();
  assert_eq!(report["rules"], serde_json::json!(defaults));
  assert!(registered.contains(&("type-per-file", true)));
  assert!(registered.contains(&(RULE, true)));
  assert_eq!(report["clean"], true);
  assert_eq!(report["summary"]["violations"], 0);
  assert_eq!(report["summary"]["warnings"], 1);
  assert_eq!(report["summary"]["warnings_by_rule"], serde_json::json!({RULE: 1}));
  assert_eq!(report["warnings"][0]["rule"], RULE);
  let text = check("journal/port.rs", source, "text", "");
  assert_eq!(text.status.code(), Some(0), "{text:?}");
  let stdout = String::from_utf8(text.stdout).unwrap();
  assert!(stdout.contains("warning[type-file-name]:"), "{stdout}");
  assert!(stdout.contains("warnings by rule: type-file-name=1"), "{stdout}");
  assert!(stdout.contains("1 files, 0 violations, 1 warnings, 0 parse failures"), "{stdout}");
}

#[test]
fn rules_json_error_policy_emits_violations_and_fails() {
  let source = "/// Journal interface.\npub trait JournalPort {}";
  let output = check_with_severity("journal/port.rs", source, "json", "", "error");
  assert_eq!(output.status.code(), Some(1), "{output:?}");
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  assert_eq!(report["clean"], false);
  assert_eq!(report["summary"]["violations"], 1);
  assert_eq!(report["summary"]["violations_by_rule"], serde_json::json!({RULE: 1}));
  assert_eq!(report["summary"]["warnings"], 0);
  assert_eq!(report["summary"]["warnings_by_rule"], serde_json::json!({}));
  assert_eq!(report["violations"][0]["rule"], RULE);
  let text = check_with_severity("journal/port.rs", source, "text", "", "error");
  assert_eq!(text.status.code(), Some(1), "{text:?}");
  let stdout = String::from_utf8(text.stdout).unwrap();
  assert!(stdout.contains("error[type-file-name]:"), "{stdout}");
  assert!(stdout.contains("warnings by rule: none"), "{stdout}");
}

#[test]
fn uses_the_same_declarations_and_paths_as_type_per_file() {
  let source = "#[cfg(a)] pub trait JournalPort {}\n#[cfg(not(a))] pub trait JournalPort {}";
  for path in ["tests/port.rs", "port_test.rs", "port_tests.rs", "tests.rs"] {
    let output = check(path, source, "json", RULE);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["clean"], true);
    assert_eq!(report["summary"]["violations"], 0);
    assert_eq!(report["summary"]["warnings"], 0);
  }
  let output = check("tests/ui/port.rs", source, "json", RULE);
  assert_eq!(output.status.code(), Some(0), "{output:?}");
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  assert_eq!(report["summary"]["violations"], 0);
  assert_eq!(report["summary"]["warnings"], 1);
  assert_eq!(report["summary"]["warnings_by_rule"], serde_json::json!({RULE: 1}));
  assert_eq!(report["warnings"][0]["rule"], RULE);
  let output =
    check("journal_port.rs", "pub trait r#JournalPort {} pub type Alias = (); pub(crate) struct Hidden;", "json", RULE);
  assert_eq!(output.status.code(), Some(0), "{output:?}");
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  assert_eq!(report["summary"]["warnings"], 0);
}

#[test]
fn full_names_in_text_and_json() {
  for (parent, shortened, expected, name, kind) in [
    ("journal", "port", "journal_port", "JournalPort", "trait"),
    ("read_journal", "port", "read_journal_port", "ReadJournalPort", "trait"),
    ("durable_state", "store_port", "durable_state_store_port", "DurableStateStorePort", "trait"),
    ("snapshot", "store_port", "snapshot_store_port", "SnapshotStorePort", "trait"),
    ("http", "server", "http_server", "HTTPServer", "enum"),
    ("value", "id", "value2_id", "Value2Id", "struct"),
  ] {
    let source = format!("pub {kind} {name} {{}}");
    let path = format!("{parent}/{shortened}.rs");
    for format in ["text", "json"] {
      let output = check(&path, &source, format, RULE);
      assert_eq!(output.status.code(), Some(0), "{output:?}");
      if format == "json" {
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["summary"]["violations"], 0);
        assert_eq!(report["summary"]["warnings"], 1);
        assert_eq!(report["summary"]["warnings_by_rule"], serde_json::json!({RULE: 1}));
        assert_eq!(report["warnings"][0]["rule"], RULE);
      }
      let text = String::from_utf8(output.stdout).unwrap().replace("\\\\", "/").replace('\\', "/");
      for detail in [&format!("crates/pkg/src/{path}"), name, &format!("{expected}.rs"), RULE] {
        assert!(text.contains(detail), "missing {detail} in {text}");
      }
      if format == "text" {
        assert!(text.contains("warning[type-file-name]:"), "{text}");
      }
      let full = check(&format!("{parent}/{expected}.rs"), &source, format, RULE);
      assert_eq!(full.status.code(), Some(0), "{full:?}");
      if format == "json" {
        let report: Value = serde_json::from_slice(&full.stdout).unwrap();
        assert_eq!(report["summary"]["warnings"], 0);
      }
    }
  }
}

#[test]
fn every_byte_of_the_full_leaf_matters() {
  let source = "pub trait JournalPort {}";
  for leaf in ["Journal_port.rs", "journal-port.rs", "journal_pors.rs", "journal_ports.rs"] {
    let output = check(&format!("journal/{leaf}"), source, "json", RULE);
    assert_eq!(output.status.code(), Some(0), "{leaf}: {output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["summary"]["parse_failures"], 0);
    assert_eq!(report["summary"]["violations"], 0);
    assert_eq!(report["summary"]["warnings"], 1);
    let finding = &report["warnings"][0];
    assert_eq!(finding["rule"], RULE);
    assert!(finding["message"].as_str().unwrap().contains("`journal_port.rs`"), "{finding}");
  }
  let exact = check("journal/journal_port.rs", source, "json", RULE);
  assert_eq!(exact.status.code(), Some(0), "{exact:?}");
  let report: Value = serde_json::from_slice(&exact.stdout).unwrap();
  assert_eq!(report["clean"], true);
  assert_eq!(report["summary"]["violations"], 0);
  assert_eq!(report["summary"]["warnings"], 0);
}

#[test]
fn multi_type_and_name_findings_are_independent() {
  let output = check(
    "journal/journal_port.rs",
    "pub trait JournalPort {}\npub enum Extra {}",
    "json",
    "type-per-file,type-file-name",
  );
  assert_eq!(output.status.code(), Some(1), "{output:?}");
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  assert_eq!(report["summary"]["violations_by_rule"], serde_json::json!({"type-per-file":1}));
  assert_eq!(report["summary"]["warnings_by_rule"], serde_json::json!({RULE:1}));
  assert_eq!(report["summary"]["violations"], 1);
  assert_eq!(report["summary"]["warnings"], 1);
  assert_eq!(report["violations"][0]["rule"], "type-per-file");
  assert_eq!(report["warnings"][0]["rule"], RULE);
  for finding in [&report["violations"][0], &report["warnings"][0]] {
    assert_eq!(finding["line"], 2, "{finding}");
    assert!(finding["message"].as_str().unwrap().contains("`Extra`"), "{finding}");
  }
}

#[derive(Clone, Copy, PartialEq)]
enum View {
  Faithful,
  ParentSuppliesPrefix,
  OmitTypeCount,
  PromoteWarningToError,
  DemoteErrorToWarning,
}

fn observe(state: &Value, view: View) -> Value {
  let decl = &state["decl"];
  let name = decl["name"].as_str().unwrap();
  let kind = decl["kind"].as_str().unwrap();
  let visibility = state["visibility"].as_str().unwrap();
  let parent = decl["parent"].as_str().unwrap();
  let full = decl["full"].as_str().unwrap();
  let mut leaf = state["leaf"].as_str().unwrap();
  // Simulate a checker that accepts a prefix from the enclosing directory.
  if view == View::ParentSuppliesPrefix && leaf == decl["short"] && format!("{parent}_{leaf}") == full {
    leaf = full;
  }
  let path = format!("{parent}/{leaf}");
  let mut source = format!("{visibility} {kind} {name} {{}}");
  if state["extra"].as_bool().unwrap() {
    source.push_str("\npub enum Extra {}");
  }
  let rules = if view == View::OmitTypeCount { RULE } else { "type-per-file,type-file-name" };
  let severity = match view {
    | View::PromoteWarningToError => "error",
    | View::DemoteErrorToWarning => "warn",
    | _ => state["severity"].as_str().unwrap(),
  };
  let output = check_with_severity(&path, &source, "json", rules, severity);
  let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{output:?}"));
  let violations = report["violations"].as_array().unwrap();
  let warnings = report["warnings"].as_array().unwrap();
  assert_eq!(report["summary"]["files_checked"], 1);
  assert_eq!(report["summary"]["parse_failures"], 0);
  assert_eq!(report["summary"]["violations"], violations.len());
  assert_eq!(report["summary"]["warnings"], warnings.len());
  assert_eq!(output.status.code(), Some(i32::from(!violations.is_empty())), "{output:?}");
  let mut seen = json!({
    "wrongName": false,
    "wrongExtra": false,
    "multiple": false,
    "nameFinding": "clean",
    "extraFinding": "clean",
    "status": output.status.code().unwrap(),
  });
  for (collection, findings, grade) in [("warnings", warnings, "warn"), ("violations", violations, "error")] {
    for finding in findings {
      assert_eq!(finding["path"].as_str().unwrap().replace('\\', "/"), format!("crates/pkg/src/{path}"));
      let message = finding["message"].as_str().unwrap();
      match (finding["rule"].as_str().unwrap(), finding["line"].as_u64().unwrap(), collection) {
        | (RULE, 1, _) => {
          assert!(message.contains(&format!("`{name}`")) && message.contains(&format!("`{full}`")), "{finding}");
          assert_eq!(seen["nameFinding"], "clean", "duplicate name finding in {report}");
          assert_eq!(seen["wrongName"], false, "duplicate wrongName in {report}");
          seen["nameFinding"] = json!(grade);
          seen["wrongName"] = true.into();
        },
        | (RULE, 2, _) => {
          assert!(message.contains("`Extra`") && message.contains("`extra.rs`"), "{finding}");
          assert_eq!(seen["extraFinding"], "clean", "duplicate extra finding in {report}");
          assert_eq!(seen["wrongExtra"], false, "duplicate wrongExtra in {report}");
          seen["extraFinding"] = json!(grade);
          seen["wrongExtra"] = true.into();
        },
        | ("type-per-file", 2, "violations") => {
          assert_eq!(seen["multiple"], false, "duplicate multiple in {report}");
          seen["multiple"] = true.into();
        },
        | _ => panic!("unexpected {collection} finding {finding}"),
      }
    }
  }
  seen
}

fn replay(view: View) -> Vec<(usize, &'static str)> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("type_file_name_traces.json")).unwrap();
  assert_eq!(traces.len(), 1);
  assert_eq!(traces[0].len(), 21);
  let mut differences = Vec::new();
  for (step, state) in traces[0].iter().enumerate() {
    let observed = observe(state, view);
    for field in ["wrongName", "wrongExtra", "multiple", "nameFinding", "extraFinding", "status"] {
      if observed[field] != state[field] {
        differences.push((step, field));
      }
    }
  }
  differences
}

#[test]
fn replay_type_file_name() {
  assert_eq!(replay(View::Faithful), vec![]);
}

#[test]
fn catches_parent_prefix_omission() {
  assert_eq!(
    replay(View::ParentSuppliesPrefix),
    vec![
      (1, "wrongName"),
      (1, "nameFinding"),
      (2, "wrongName"),
      (2, "nameFinding"),
      (4, "wrongName"),
      (4, "nameFinding"),
      (6, "wrongName"),
      (6, "nameFinding"),
      (8, "wrongName"),
      (8, "nameFinding"),
      (17, "wrongName"),
      (17, "nameFinding"),
      (17, "status"),
    ]
  );
}

#[test]
fn catches_missing_type_count() {
  assert_eq!(
    replay(View::OmitTypeCount),
    vec![(14, "multiple"), (14, "status"), (15, "multiple"), (15, "status"), (16, "multiple"), (16, "status"),]
  );
}

#[test]
fn catches_promoted_warning() {
  assert_eq!(
    replay(View::PromoteWarningToError),
    vec![
      (1, "nameFinding"),
      (1, "status"),
      (2, "nameFinding"),
      (2, "status"),
      (4, "nameFinding"),
      (4, "status"),
      (6, "nameFinding"),
      (6, "status"),
      (8, "nameFinding"),
      (8, "status"),
      (10, "nameFinding"),
      (10, "status"),
      (13, "extraFinding"),
      (13, "status"),
      (14, "extraFinding"),
      (15, "nameFinding"),
      (16, "nameFinding"),
      (16, "extraFinding"),
      (20, "extraFinding"),
      (20, "status"),
    ]
  );
}

#[test]
fn catches_demoted_error() {
  assert_eq!(
    replay(View::DemoteErrorToWarning),
    vec![(17, "nameFinding"), (17, "status"), (19, "extraFinding"), (19, "status"),]
  );
}
