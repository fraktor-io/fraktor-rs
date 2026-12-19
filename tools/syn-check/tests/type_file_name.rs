// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  process::{Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;
use syn_check::rule_ids;

const RULE: &str = "type-file-name";

fn check(path: &str, source: &str, format: &str, rules: &str) -> Output {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root =
    env::temp_dir().join(format!("type-file-name-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir(&root).unwrap();
  assert!(std::path::Path::new(path).components().all(|part| matches!(part, std::path::Component::Normal(_))));
  let file = root.join("crates/pkg/src").join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, source).unwrap();
  let mut command = Command::new(env!("CARGO_BIN_EXE_syn-check"));
  command.current_dir(&root).args(["--format", format]);
  if !rules.is_empty() {
    command.args(["--rules", rules]);
  }
  let output = command.arg("crates/pkg").output().unwrap();
  fs::remove_dir_all(root).unwrap();
  output
}

#[test]
fn only_the_name_rule_is_opt_in() {
  let output = check("journal/port.rs", "/// Journal interface.\npub trait JournalPort {}", "json", "");
  assert_eq!(output.status.code(), Some(0), "{output:?}");
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  let registered = rule_ids();
  let defaults: Vec<_> = registered.iter().filter_map(|(id, enabled)| enabled.then_some(*id)).collect();
  assert_eq!(report["rules"], serde_json::json!(defaults));
  assert!(registered.contains(&("type-per-file", true)));
  assert!(registered.contains(&(RULE, false)));
}

#[test]
fn uses_the_same_declarations_and_paths_as_type_per_file() {
  let source = "#[cfg(a)] pub trait JournalPort {}\n#[cfg(not(a))] pub trait JournalPort {}";
  for path in ["tests/port.rs", "port_test.rs", "port_tests.rs", "tests.rs"] {
    let output = check(path, source, "json", RULE);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
  }
  let output = check("tests/ui/port.rs", source, "json", RULE);
  assert_eq!(output.status.code(), Some(1), "{output:?}");
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  assert_eq!(report["summary"]["violations"], 1);
  let output =
    check("journal_port.rs", "pub trait r#JournalPort {} pub type Alias = (); pub(crate) struct Hidden;", "json", RULE);
  assert_eq!(output.status.code(), Some(0), "{output:?}");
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
      assert_eq!(output.status.code(), Some(1), "{output:?}");
      let text = String::from_utf8(output.stdout).unwrap().replace("\\\\", "/").replace('\\', "/");
      for detail in [&format!("crates/pkg/src/{path}"), name, &format!("{expected}.rs"), RULE] {
        assert!(text.contains(detail), "missing {detail} in {text}");
      }
      let full = check(&format!("{parent}/{expected}.rs"), &source, format, RULE);
      assert_eq!(full.status.code(), Some(0), "{full:?}");
    }
  }
}

#[test]
fn every_byte_of_the_full_leaf_matters() {
  let source = "pub trait JournalPort {}";
  for leaf in ["Journal_port.rs", "journal-port.rs", "journal_pors.rs", "journal_ports.rs"] {
    let output = check(&format!("journal/{leaf}"), source, "json", RULE);
    assert_eq!(output.status.code(), Some(1), "{leaf}: {output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["summary"]["parse_failures"], 0);
    assert_eq!(report["summary"]["violations"], 1);
    let finding = &report["violations"][0];
    assert_eq!(finding["rule"], RULE);
    assert!(finding["message"].as_str().unwrap().contains("`journal_port.rs`"), "{finding}");
  }
  let exact = check("journal/journal_port.rs", source, "json", RULE);
  assert_eq!(exact.status.code(), Some(0), "{exact:?}");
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
  assert_eq!(report["summary"]["violations_by_rule"], serde_json::json!({"type-per-file":1,"type-file-name":1}));
  for finding in report["violations"].as_array().unwrap() {
    assert_eq!(finding["line"], 2, "{finding}");
    assert!(finding["message"].as_str().unwrap().contains("`Extra`"), "{finding}");
  }
}

#[derive(Clone, Copy, PartialEq)]
enum View {
  Faithful,
  ParentSuppliesPrefix,
  OmitTypeCount,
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
  let output = check(&path, &source, "json", rules);
  let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{output:?}"));
  let findings = report["violations"].as_array().unwrap();
  assert_eq!(report["summary"]["files_checked"], 1);
  assert_eq!(report["summary"]["parse_failures"], 0);
  assert_eq!(output.status.code(), Some(i32::from(!findings.is_empty())), "{output:?}");
  let mut seen = serde_json::json!({"wrongName":false, "wrongExtra":false, "multiple":false});
  for finding in findings {
    assert_eq!(finding["path"].as_str().unwrap().replace('\\', "/"), format!("crates/pkg/src/{path}"));
    let message = finding["message"].as_str().unwrap();
    let field = match (finding["rule"].as_str().unwrap(), finding["line"].as_u64().unwrap()) {
      | (RULE, 1) => {
        assert!(message.contains(&format!("`{name}`")) && message.contains(&format!("`{full}`")), "{finding}");
        "wrongName"
      },
      | (RULE, 2) => {
        assert!(message.contains("`Extra`") && message.contains("`extra.rs`"), "{finding}");
        "wrongExtra"
      },
      | ("type-per-file", 2) => "multiple",
      | _ => panic!("unexpected diagnostic {finding}"),
    };
    assert_eq!(seen[field], false, "duplicate {field} in {report}");
    seen[field] = true.into();
  }
  seen
}

fn replay(view: View) -> Vec<(usize, &'static str)> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("type_file_name_traces.json")).unwrap();
  assert_eq!(traces.len(), 1);
  assert_eq!(traces[0].len(), 17);
  let mut differences = Vec::new();
  for (step, state) in traces[0].iter().enumerate() {
    let observed = observe(state, view);
    for field in ["wrongName", "wrongExtra", "multiple"] {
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
    vec![(1, "wrongName"), (2, "wrongName"), (4, "wrongName"), (6, "wrongName"), (8, "wrongName"),]
  );
}

#[test]
fn catches_missing_type_count() {
  assert_eq!(replay(View::OmitTypeCount), vec![(14, "multiple"), (15, "multiple"), (16, "multiple")]);
}
