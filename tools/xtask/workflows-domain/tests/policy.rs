// SPDX-License-Identifier: Apache-2.0
use workflows_domain::{
  accepts_workflow, action_allowed, main_cadence_fault, main_push_fault, should_run_workflows, MainCadence, MainCadenceFault,
  MainPushConcurrency, MainPushFault, Policy,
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

#[test]
fn main_cadence_fault_truth_table() {
  for bits in 0..8 {
    let fault = main_cadence_fault(&MainCadence {
      heavy_on_push: bits & 1 != 0,
      heavy_hourly: bits & 2 != 0,
      smoke_shape: bits & 4 != 0,
    });
    let expected = match bits {
      | 6 => None,
      | b if b & 1 != 0 => Some(MainCadenceFault::HeavyOnPush),
      | b if b & 2 == 0 => Some(MainCadenceFault::NoHourlySchedule),
      | _ => Some(MainCadenceFault::SmokeGrown),
    };
    assert_eq!(fault, expected, "case {bits}");
  }
}

#[test]
fn caches_are_written_only_by_main_push_or_schedule() {
  let policy = Policy {
    layout: true,
    gate: true,
    routing: true,
    cache_write: false,
    push: false,
    main: false,
    external: false,
    revision_length: 0,
    lower_hex: false,
    cancelled: false,
    tests: true,
    lints: true,
  };
  for (event, allowed) in [("push", true), ("schedule", true), ("pull_request", false), ("merge_group", false)] {
    let guard = format!("${{{{ github.event_name == '{event}' && github.ref == 'refs/heads/main' }}}}");
    let cache = format!("Swatinem/rust-cache@{}", "a".repeat(40));
    assert_eq!(action_allowed(&policy, &cache, Some(&guard)), allowed, "{event}");
  }
}

#[test]
fn heavy_run_due_truth_table() {
  use workflows_domain::{heavy_run_due, interval_elapsed, LastHeavyRun, LastOutcome};
  assert!(heavy_run_due(None));
  for outcome in [LastOutcome::Running, LastOutcome::Succeeded, LastOutcome::Failed] {
    for same_head in [false, true] {
      for interval_elapsed in [false, true] {
        let due = heavy_run_due(Some(LastHeavyRun { same_head, outcome, interval_elapsed }));
        let expected = interval_elapsed
          && match outcome {
            | LastOutcome::Running => false,
            | LastOutcome::Failed => true,
            | LastOutcome::Succeeded => !same_head,
          };
        assert_eq!(due, expected, "{outcome:?} same_head={same_head} elapsed={interval_elapsed}");
      }
    }
  }
  assert!(!interval_elapsed(54));
  assert!(interval_elapsed(55));
  assert!(interval_elapsed(u64::MAX));
}

#[test]
fn cargo_mutants_fault_truth_table() {
  use workflows_domain::cargo_mutants::{fault, Fault, Findings};
  let clean = Findings {
    baseline_ok: true,
    shard_failed: false,
    shard_missing: false,
    shard_unexpected: false,
    no_mutants: false,
    unaccounted: false,
    timeout: false,
    missed: false,
  };
  assert_eq!(fault(clean), None);
  assert_eq!(fault(Findings { baseline_ok: false, ..clean }), Some(Fault::BaselineFailed));
  assert_eq!(fault(Findings { shard_failed: true, ..clean }), Some(Fault::ShardFailed));
  assert_eq!(fault(Findings { shard_missing: true, ..clean }), Some(Fault::MissingShard));
  assert_eq!(fault(Findings { shard_unexpected: true, ..clean }), Some(Fault::UnexpectedShard));
  assert_eq!(fault(Findings { no_mutants: true, ..clean }), Some(Fault::NoMutants));
  assert_eq!(fault(Findings { unaccounted: true, ..clean }), Some(Fault::Unaccounted));
  assert_eq!(fault(Findings { missed: true, ..clean }), Some(Fault::Missed));
  assert_eq!(fault(Findings { timeout: true, ..clean }), Some(Fault::Timeout));
  assert_eq!(
    fault(Findings { timeout: true, missed: true, ..clean }),
    Some(Fault::Timeout),
    "timeouts are named before missed mutants"
  );
  assert_eq!(
    fault(Findings { baseline_ok: false, shard_failed: true, ..clean }),
    Some(Fault::BaselineFailed),
    "a failed baseline is named before shard faults"
  );
}
