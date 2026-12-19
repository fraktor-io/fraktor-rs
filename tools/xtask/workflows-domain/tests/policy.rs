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
fn cargo_mutants_baseline_rules() {
  use workflows_domain::cargo_mutants::{
    filter_fault, minimum_timeout, mutant_timeout, raise_wait, BaselineFault, Filter, TestWait, BASELINE_SECS_LIMIT,
    MAXIMUM_TEST_TIMEOUT_SECS,
  };
  assert_eq!(filter_fault(false, Filter::Absent), None);
  assert_eq!(filter_fault(true, Filter::Name), None);
  assert_eq!(filter_fault(true, Filter::Absent), Some(BaselineFault::UnfilteredMbt));
  assert_eq!(filter_fault(false, Filter::Option), Some(BaselineFault::FilterIsOption));
  assert_eq!(filter_fault(true, Filter::Option), Some(BaselineFault::FilterIsOption));
  let waits = [
    TestWait { selected: true, wait_secs: 60 },
    TestWait { selected: false, wait_secs: 600 },
    TestWait { selected: true, wait_secs: 5 },
  ];
  assert_eq!(waits.into_iter().fold(0, raise_wait), 60, "an unselected 600s wait is not charged");
  assert_eq!(raise_wait(30, TestWait { selected: false, wait_secs: 900 }), 30);
  assert_eq!(raise_wait(30, TestWait { selected: true, wait_secs: 10 }), 30);
  assert_eq!(mutant_timeout(0, 10, 60, 3), Err(BaselineFault::NoTests));
  assert_eq!(mutant_timeout(1657, 0, 60, 1), Ok(80), "the longest wait plus the cargo-mutants minimum");
  assert_eq!(mutant_timeout(1657, 25, 60, 3), Ok(200), "the 60s wait dilated three times, plus 20s");
  assert_eq!(mutant_timeout(1657, 41, 60, 3), Ok(205), "five times a long baseline");
  assert_eq!(mutant_timeout(30, 12, 0, 3), Ok(60), "no selected wait leaves five times the baseline");
  assert_eq!(mutant_timeout(1, u64::MAX, 0, 1), Ok(BASELINE_SECS_LIMIT * 5), "a long baseline does not overflow");
  assert_eq!(minimum_timeout(60, u64::MAX), MAXIMUM_TEST_TIMEOUT_SECS, "a huge factor does not overflow");
}

#[test]
fn cargo_mutants_plan_refuses_a_run_that_cannot_finish() {
  use workflows_domain::cargo_mutants::{budget_fault, largest_shard, mutant_timeout, test_budget_secs, BaselineFault};
  let plan = |passed, secs, mutants, shards, minutes, wait| {
    let timeout = mutant_timeout(passed, secs, wait, 1)?;
    budget_fault(secs, mutants, shards, minutes, timeout).map_or(Ok(timeout), Err)
  };
  assert_eq!(test_budget_secs(360), 19_800, "330 of the shard job's 360 minutes");
  assert_eq!(test_budget_secs(40), 600, "10 of the CounterMatrix job's 40 minutes");
  assert_eq!(test_budget_secs(20), 0, "a job shorter than the reserve leaves nothing");
  assert_eq!(test_budget_secs(u64::MAX), 0, "an overflowing limit leaves nothing");
  assert_eq!(budget_fault(15, 40, 1, 40, 80), None, "40 mutants x 15s fit 600s");
  assert_eq!(budget_fault(16, 40, 1, 40, 80), Some(BaselineFault::OverBudget), "40 x 16s do not");
  assert_eq!(budget_fault(12, 36, 1, 40, 1820), Some(BaselineFault::TimeoutOverBudget), "1820s alone exceeds 600s");
  assert_eq!(budget_fault(12, 36, 1, 40, 600), None, "a timeout equal to the budget fits");
  assert_eq!(budget_fault(1, 1, 1, 40, 601), Some(BaselineFault::TimeoutOverBudget));
  assert_eq!(largest_shard(10713, 64), 168);
  assert_eq!(largest_shard(128, 64), 2);
  assert_eq!(largest_shard(129, 64), 3);
  assert_eq!(largest_shard(5, 0), 5);
  assert_eq!(plan(1657, 11, 10713, 64, 360, 60), Ok(80));
  assert_eq!(plan(1840, 600, 10713, 64, 360, 600), Err(BaselineFault::OverBudget), "mbt=true with test_filter=kernel");
  assert_eq!(plan(1, 117, 10713, 64, 360, 0), Ok(585), "117s fits");
  assert_eq!(plan(1, 118, 10713, 64, 360, 0), Err(BaselineFault::OverBudget));
  assert_eq!(plan(1, 1, u64::MAX, 1, 360, 0), Err(BaselineFault::OverBudget), "a huge product does not wrap");
  assert_eq!(plan(0, 11, 10713, 64, 360, 60), Err(BaselineFault::NoTests));
  assert_eq!(plan(1657, 11, 0, 64, 360, 60), Err(BaselineFault::NoMutants));
}
