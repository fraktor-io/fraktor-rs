// SPDX-License-Identifier: Apache-2.0
//! Cases for `direct-context-id` (#4064): the calls that shipped #3952 and #3966 are reported, and
//! their fixes are not.
use std::path::PathBuf;

use syn_check::{layout::Layout, options::Options};

const CRATES: &str = "tests/ui/synthetic/direct-context-id/crates";

/// The findings in `file`, as the line and the name in the message.
fn findings(file: &str) -> Vec<(usize, String)> {
  let options = Options { layout: Layout::Ng, rules: Some(vec!["direct-context-id".to_string()]) };
  let report = syn_check::run(&[PathBuf::from(CRATES).join(file)], &options).expect("run the checker");
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  let name = |message: &str| message.split('`').nth(1).expect("the message names the call").to_string();
  report.violations.iter().map(|found| (found.position.line, name(&found.message))).collect()
}

fn found(name: &str, lines: &[usize]) -> Vec<(usize, String)> {
  lines.iter().map(|line| (*line, name.to_string())).collect()
}

#[test]
fn the_rule_is_enabled_by_default() {
  assert!(syn_check::rule_ids().contains(&("direct-context-id", true)));
}

#[test]
fn the_frame_of_issue_3952_is_reported_until_it_takes_the_effective_name() {
  assert_eq!(findings("sample/src/cell_activity_before.rs"), found("context_id", &[12]));
  assert_eq!(findings("sample/src/cell_activity_after.rs"), []);
}

#[test]
fn the_turn_of_issue_3966_is_reported_until_it_asks_the_system() {
  assert_eq!(findings("sample/src/interpreter_turn_before.rs"), found("execution_context_id", &[2, 12, 16]));
  assert_eq!(findings("sample/src/interpreter_turn_after.rs"), []);
}

/// 3: an import under another name. 13: the function as a value. 14: an argument of a macro. 23: a
/// field that holds a host. 27: a function named `context_id` that asks the linked host itself.
#[test]
fn every_way_to_ask_the_host_is_reported() {
  let found: Vec<usize> = findings("sample/src/forbidden_forms.rs").into_iter().map(|(line, _)| line).collect();
  assert_eq!(found, [3, 6, 7, 8, 9, 10, 11, 12, 13, 14, 23, 27]);
}

#[test]
fn recorded_names_and_the_hosts_themselves_are_not_reported() {
  assert_eq!(findings("sample/src/allowed_forms.rs"), []);
}

#[test]
fn the_files_that_define_the_name_are_exempt() {
  for file in [
    "actor/port/src/execution_host.rs",
    "actor/port/src/lib.rs",
    "actor/kernel/src/kernel/sync/owner_record.rs",
    "actor/kernel/src/kernel/sync/reentrant_cell.rs",
  ] {
    assert_eq!(findings(file), [], "{file}");
  }
}

/// The helper takes the name of the host from `OwnerRecord::caller`, so its file has no exemption.
#[test]
fn the_file_of_the_helper_is_not_exempt() {
  assert_eq!(findings("actor/kernel/src/kernel/execution_host.rs"), found("execution_context_id", &[6]));
}

#[test]
fn test_files_are_out_of_scope() {
  assert_eq!(findings("sample/src/interpreter_turn_test.rs"), []);
}
