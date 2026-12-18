// SPDX-License-Identifier: Apache-2.0
use workflows_domain::{
  accepts_workflow, action_allowed, main_push_fault, should_run_workflows, MainPushConcurrency, MainPushFault, Policy,
};

#[test]
fn cache_and_completion_truth_table() {
  for flags in 0..64 {
    let policy = Policy {
      layout: true,
      gate: true,
      routing: true,
      cache_write: flags & 1 != 0,
      push: flags & 2 != 0,
      main: flags & 4 != 0,
      external: false,
      revision_length: 0,
      lower_hex: false,
      cancelled: flags & 8 != 0,
      tests: flags & 16 != 0,
      lints: flags & 32 != 0,
    };
    let allowed = (flags & 1 == 0 || flags & 6 == 6) && flags & 56 == 48;
    assert_eq!(accepts_workflow(&policy), allowed);
    for (rev, valid) in [
      ("1".repeat(40), true),
      ("A".repeat(40), false),
      ("a".repeat(41), false),
      ("b".repeat(39), false),
      ("z".repeat(40), false),
    ] {
      assert_eq!(action_allowed(&policy, &format!("a/b@{rev}"), None), valid && allowed)
    }
  }
}

#[test]
fn workflow_selection_truth_table() {
  for bits in 0..16 {
    let selected = should_run_workflows(bits & 8 != 0, bits & 4 != 0, bits & 2 != 0, bits & 1 != 0);
    assert_eq!(selected, matches!(bits, 0 | 2 | 3 | 8..=15), "case {bits}");
  }
}

#[test]
fn main_push_fault_truth_table() {
  for bits in 0..16 {
    let fault = main_push_fault(&MainPushConcurrency {
      block: bits & 1 != 0,
      group_names_sha: bits & 2 != 0,
      cancel_reviewed: bits & 4 != 0,
      group_reviewed: bits & 8 != 0,
    });
    let expected = match bits {
      | 15 => None,
      | b if b & 1 == 0 => Some(MainPushFault::NoConcurrency),
      | b if b & 2 == 0 => Some(MainPushFault::GroupWithoutSha),
      | b if b & 4 == 0 => Some(MainPushFault::CancelsMainPush),
      | _ => Some(MainPushFault::GroupChanged),
    };
    assert_eq!(fault, expected, "case {bits}");
  }
}
