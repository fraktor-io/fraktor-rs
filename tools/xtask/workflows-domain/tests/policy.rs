// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeSet;

use workflows_domain::{
  accepts_workflow, action_allowed, contract::IGNORED_TEST_SHARDS, job_with_continue_on_error, main_cadence_fault,
  main_push_fault,
  publisher_queue::{publisher_queue_fault, PublisherQueue, PublisherQueueFault},
  release_tags::is_uninitialized_version,
  should_run_workflows, MainCadence, MainCadenceFault, MainPushConcurrency, MainPushFault, Policy,
};

#[test]
fn job_key_presence_identifies_the_first_offending_job() {
  let clean = ("clean", false);
  let first = ("new-job", true);
  let second = ("another-job", true);
  assert_eq!(job_with_continue_on_error::<&str>(&[]), None);
  assert_eq!(job_with_continue_on_error(&[clean, clean]), None);
  assert_eq!(job_with_continue_on_error(&[first, clean]), Some(&"new-job"));
  assert_eq!(job_with_continue_on_error(&[clean, first, second]), Some(&"new-job"));
  assert_eq!(job_with_continue_on_error(&[clean, clean, second]), Some(&"another-job"));
}

#[test]
fn cache_and_completion_truth_table() {
  for flags in 0..64 {
    let policy = Policy {
      layout:          true,
      gate:            true,
      routing:         true,
      cache_write:     flags & 1 != 0,
      push:            flags & 2 != 0,
      main:            flags & 4 != 0,
      external:        false,
      revision_length: 0,
      lower_hex:       false,
      cancelled:       flags & 8 != 0,
      tests:           flags & 16 != 0,
      lints:           flags & 32 != 0,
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
fn publisher_queue_fault_truth_table() {
  for bits in 0..32 {
    let queue = PublisherQueue {
      one_queue:    bits & 16 != 0,
      keeps_own:    bits & 8 != 0,
      keeps_active: bits & 4 != 0,
      never_silent: bits & 2 != 0,
      jobs_limited: bits & 1 != 0,
    };
    let expected = match bits {
      | 0..=15 => Some(PublisherQueueFault::SplitQueue),
      | 16..=23 => Some(PublisherQueueFault::ReplacesOwnRun),
      | 24..=27 => Some(PublisherQueueFault::CancelsActive),
      | 28 | 29 => Some(PublisherQueueFault::SilentRun),
      | 30 => Some(PublisherQueueFault::LongJob),
      | _ => None,
    };
    assert_eq!(publisher_queue_fault(&queue), expected, "case {bits}");
  }
}

#[test]
fn main_push_fault_truth_table() {
  for bits in 0..16 {
    let fault = main_push_fault(&MainPushConcurrency {
      block:           bits & 1 != 0,
      group_names_sha: bits & 2 != 0,
      cancel_reviewed: bits & 4 != 0,
      group_reviewed:  bits & 8 != 0,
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
      heavy_hourly:  bits & 2 != 0,
      smoke_shape:   bits & 4 != 0,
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
    layout:          true,
    gate:            true,
    routing:         true,
    cache_write:     false,
    push:            false,
    main:            false,
    external:        false,
    revision_length: 0,
    lower_hex:       false,
    cancelled:       false,
    tests:           true,
    lints:           true,
  };
  for (event, allowed) in [("push", true), ("schedule", true), ("pull_request", false), ("merge_group", false)] {
    let guard = format!("${{{{ github.event_name == '{event}' && github.ref == 'refs/heads/main' }}}}");
    let cache = format!("Swatinem/rust-cache@{}", "a".repeat(40));
    assert_eq!(action_allowed(&policy, &cache, Some(&guard)), allowed, "{event}");
  }
  let cache = format!("Swatinem/rust-cache@{}", "a".repeat(40));
  let hourly = "${{ (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' && inputs.hourly && \
                github.triggering_actor == 'github-actions[bot]') && github.ref == 'refs/heads/main' }}";
  assert!(action_allowed(&policy, &cache, Some(hourly)));
  for part in [
    " && github.ref == 'refs/heads/main'",
    " && github.triggering_actor == 'github-actions[bot]'",
    " && inputs.hourly",
    " && inputs.hourly && github.triggering_actor == 'github-actions[bot]'",
  ] {
    assert!(!action_allowed(&policy, &cache, Some(&hourly.replace(part, ""))), "without `{part}`");
  }
}

#[test]
fn heavy_run_due_truth_table() {
  use workflows_domain::heavy::{heavy_run_due, LastHeavyRun, LastOutcome};
  assert!(heavy_run_due(None));
  for outcome in [LastOutcome::Running, LastOutcome::Succeeded, LastOutcome::Failed] {
    for same_head in [false, true] {
      for minutes in [0, 174, 175, 719, 720, u64::MAX] {
        let due = heavy_run_due(Some(LastHeavyRun { same_head, outcome, minutes }));
        let expected = minutes >= 175
          && match outcome {
            | LastOutcome::Running => false,
            | LastOutcome::Failed => true,
            | LastOutcome::Succeeded => !same_head,
          };
        assert_eq!(due, expected, "{outcome:?} same_head={same_head} minutes={minutes}");
      }
    }
  }
}

#[test]
fn one_round_starts_the_workflow_that_waited_longest() {
  use workflows_domain::heavy::{HourlyRuns, LastHeavyRun, LastOutcome};
  let failed = |minutes| Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Failed, minutes });
  let checked = Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Succeeded, minutes: 900 });
  let running = Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, minutes: 900 });
  for (ci, lean, quint, busy, expected) in [
    (failed(176), checked, failed(190), false, vec!["quint"]),
    (failed(176), failed(200), failed(190), false, vec!["lean"]),
    (failed(190), failed(190), failed(190), false, vec!["ci"]),
    (failed(900), None, None, false, vec!["lean"]),
    (failed(174), checked, failed(174), false, vec![]),
    (failed(900), running, failed(900), false, vec![]),
    // Busy pull request CI holds a run back for at most 12 hours.
    (failed(719), failed(200), failed(700), true, vec![]),
    (failed(719), failed(720), failed(700), true, vec!["lean"]),
    (None, checked, checked, true, vec!["ci"]),
    (checked, checked, checked, true, vec![]),
  ] {
    let due = HourlyRuns { ci, lean, quint }.due(busy);
    let verdicts = [("ci", due.ci), ("lean", due.lean), ("quint", due.quint)];
    let started: Vec<_> = verdicts.into_iter().filter(|(_, due)| *due).map(|(name, _)| name).collect();
    assert_eq!(started, expected, "ci={ci:?} lean={lean:?} quint={quint:?} busy={busy}");
  }
}

#[test]
fn cargo_mutants_fault_truth_table() {
  use workflows_domain::cargo_mutants::{fault, start, Fault, Findings, JobResult};
  let clean = Findings { no_mutants: false, ..start(JobResult::Success, JobResult::Success) };
  assert_eq!(fault(clean), None);
  assert_eq!(fault(start(JobResult::Success, JobResult::Success)), Some(Fault::NoMutants));
  for result in [JobResult::Failure, JobResult::Cancelled, JobResult::Skipped] {
    assert_eq!(fault(Findings { no_mutants: false, ..start(result, JobResult::Success) }), Some(Fault::BaselineFailed));
    assert_eq!(fault(Findings { no_mutants: false, ..start(JobResult::Success, result) }), Some(Fault::ShardJobFailed));
  }
  assert_eq!(fault(Findings { shard_failed: true, ..clean }), Some(Fault::ShardFailed));
  assert_eq!(fault(Findings { shard_missing: true, ..clean }), Some(Fault::MissingShard));
  assert_eq!(fault(Findings { shard_unexpected: true, ..clean }), Some(Fault::UnexpectedShard));
  assert_eq!(fault(Findings { unaccounted: true, ..clean }), Some(Fault::Unaccounted));
  assert_eq!(fault(Findings { exit_mismatch: true, ..clean }), Some(Fault::ExitMismatch));
  assert_eq!(fault(Findings { missed: true, ..clean }), Some(Fault::Missed));
  assert_eq!(fault(Findings { timeout: true, ..clean }), Some(Fault::Timeout));
  assert_eq!(
    fault(Findings { timeout: true, missed: true, ..clean }),
    Some(Fault::Timeout),
    "timeouts are named before missed mutants"
  );
  let everything = Findings {
    baseline_ok:      false,
    shards_ok:        false,
    shard_failed:     true,
    shard_missing:    true,
    shard_unexpected: true,
    unaccounted:      true,
    exit_mismatch:    true,
    no_mutants:       true,
    timeout:          true,
    missed:           true,
  };
  assert_eq!(fault(everything), Some(Fault::BaselineFailed), "a failed baseline is named before every other fault");
  assert_eq!(
    fault(Findings { baseline_ok: true, ..everything }),
    Some(Fault::ShardJobFailed),
    "a failed shards job is named before what its artifacts say"
  );
  assert_eq!(
    fault(Findings { baseline_ok: true, shards_ok: true, ..everything }),
    Some(Fault::ShardFailed),
    "a failed shard is named before missing shards"
  );
}

#[test]
fn cargo_mutants_shard_verdict_checks_each_shard() {
  use workflows_domain::cargo_mutants::{shard_verdict, ShardRecord, ShardVerdict, Tally};
  let tally = |caught, missed, timeout, unviable| {
    let total = caught + missed + timeout + unviable;
    Tally { entries: total, total, caught, missed, timeout, unviable }
  };
  let record = |exit, t: Tally| ShardRecord { exit, listed: t.total, tally: Some(t) };
  assert_eq!(shard_verdict(&record(0, tally(2, 0, 0, 1))), ShardVerdict::Tested { timeout: false, missed: false });
  assert_eq!(shard_verdict(&record(2, tally(1, 1, 0, 0))), ShardVerdict::Tested { timeout: false, missed: true });
  assert_eq!(shard_verdict(&record(3, tally(0, 1, 1, 0))), ShardVerdict::Tested { timeout: true, missed: true });
  assert_eq!(shard_verdict(&ShardRecord { exit: 0, listed: 0, tally: None }), ShardVerdict::Empty);
  for exit in [1, 4, 70, 101] {
    assert_eq!(shard_verdict(&record(exit, tally(1, 0, 0, 0))), ShardVerdict::Failed, "exit {exit}");
  }
  assert_eq!(shard_verdict(&record(2, tally(2, 0, 0, 0))), ShardVerdict::ExitMismatch);
  assert_eq!(shard_verdict(&record(3, tally(1, 1, 0, 0))), ShardVerdict::ExitMismatch);
  assert_eq!(shard_verdict(&record(0, tally(1, 1, 0, 0))), ShardVerdict::ExitMismatch);
  assert_eq!(shard_verdict(&ShardRecord { exit: 2, listed: 0, tally: None }), ShardVerdict::Unaccounted);
  assert_eq!(shard_verdict(&ShardRecord { exit: 0, listed: 1, tally: None }), ShardVerdict::Unaccounted);
  assert_eq!(shard_verdict(&ShardRecord { listed: 1, ..record(0, tally(0, 0, 0, 0)) }), ShardVerdict::Unaccounted);
  assert_eq!(
    shard_verdict(&record(0, Tally { caught: 2, ..tally(3, 0, 0, 0) })),
    ShardVerdict::Unaccounted,
    "caught + missed + timeout + unviable must equal total"
  );
  assert_eq!(shard_verdict(&record(0, Tally { entries: 2, ..tally(3, 0, 0, 0) })), ShardVerdict::Unaccounted);
  let huge =
    Tally { entries: u64::MAX, total: u64::MAX, caught: u64::MAX, missed: 1, timeout: 0, unviable: 0 };
  assert_eq!(shard_verdict(&record(2, huge)), ShardVerdict::Unaccounted, "the sum does not wrap");
}

#[test]
fn cargo_mutants_absorb_keeps_every_fault() {
  use workflows_domain::cargo_mutants::{absorb, coverage, fault, start, Fault, JobResult, ShardVerdict};
  let f = start(JobResult::Success, JobResult::Success);
  let f = absorb(f, ShardVerdict::Tested { timeout: false, missed: true });
  let f = absorb(f, ShardVerdict::Tested { timeout: false, missed: false });
  let f = absorb(f, ShardVerdict::Empty);
  assert_eq!(fault(coverage(f, 3, 3, false)), Some(Fault::Missed), "a later clean shard does not clear a missed one");
  assert_eq!(fault(coverage(f, 4, 3, false)), Some(Fault::MissingShard));
  assert_eq!(fault(coverage(f, 3, 3, true)), Some(Fault::UnexpectedShard));
  assert_eq!(fault(coverage(absorb(f, ShardVerdict::Failed), 3, 3, false)), Some(Fault::ShardFailed));
}

#[test]
fn cargo_mutants_baseline_rules() {
  use workflows_domain::cargo_mutants::{
    filter_fault, minimum_timeout, mutant_timeout, BaselineFault, Filter, BASELINE_SECS_LIMIT,
    MAXIMUM_TEST_TIMEOUT_SECS,
  };
  assert_eq!(filter_fault(false, Filter::Absent), None);
  assert_eq!(filter_fault(true, Filter::Name), None);
  assert_eq!(filter_fault(true, Filter::Absent), Some(BaselineFault::UnfilteredMbt));
  assert_eq!(filter_fault(false, Filter::Option), Some(BaselineFault::FilterIsOption));
  assert_eq!(filter_fault(true, Filter::Option), Some(BaselineFault::FilterIsOption));
  assert_eq!(mutant_timeout(0, 10, false, 3), Err(BaselineFault::NoTests));
  assert_eq!(mutant_timeout(1657, 0, false, 1), Ok(80), "the longest wait plus the cargo-mutants minimum");
  assert_eq!(mutant_timeout(1657, 15, false, 1), Ok(80));
  assert_eq!(mutant_timeout(1657, 25, false, 3), Ok(200), "the 60s wait dilated three times, plus 20s");
  assert_eq!(mutant_timeout(1657, 41, false, 3), Ok(205), "five times a long baseline");
  assert_eq!(mutant_timeout(12, 30, true, 3), Ok(1820), "the 600s MBT wait dilated three times, plus 20s");
  assert_eq!(mutant_timeout(1, u64::MAX, false, 1), Ok(BASELINE_SECS_LIMIT * 5), "a long baseline does not overflow");
  assert_eq!(minimum_timeout(false, u64::MAX), MAXIMUM_TEST_TIMEOUT_SECS, "a huge factor does not overflow");
}

#[test]
fn cargo_mutants_plan_refuses_a_run_that_cannot_finish() {
  use workflows_domain::cargo_mutants::{budget_fault, largest_shard, mutant_timeout, BaselineFault, SHARD_TEST_SECS};
  let plan = |passed, secs, mutants, shards| {
    let timeout = mutant_timeout(passed, secs, false, 1)?;
    budget_fault(secs, mutants, shards).map_or(Ok(timeout), Err)
  };
  assert_eq!(largest_shard(10713, 64), 168);
  assert_eq!(largest_shard(128, 64), 2);
  assert_eq!(largest_shard(129, 64), 3);
  assert_eq!(largest_shard(5, 0), 5);
  assert_eq!(plan(1657, 11, 10713, 64), Ok(80));
  assert_eq!(plan(1840, 600, 10713, 64), Err(BaselineFault::OverBudget), "mbt=true with test_filter=kernel");
  assert_eq!(plan(1, SHARD_TEST_SECS / 168, 10713, 64), Ok(SHARD_TEST_SECS / 168 * 5), "117s fits");
  assert_eq!(plan(1, SHARD_TEST_SECS / 168 + 1, 10713, 64), Err(BaselineFault::OverBudget));
  assert_eq!(plan(1, 1, u64::MAX, 1), Err(BaselineFault::OverBudget), "a huge product does not wrap");
  assert_eq!(plan(0, 11, 10713, 64), Err(BaselineFault::NoTests));
  assert_eq!(plan(1657, 11, 0, 64), Err(BaselineFault::NoMutants));
}

#[test]
fn cargo_mutants_all_unviable_shard_tests_nothing() {
  use workflows_domain::cargo_mutants::{shard_verdict, ShardRecord, ShardVerdict, Tally};
  let t = Tally { entries: 3, total: 3, caught: 0, missed: 0, timeout: 0, unviable: 3 };
  assert_eq!(shard_verdict(&ShardRecord { exit: 0, listed: 3, tally: Some(t) }), ShardVerdict::Empty);
}

#[test]
fn the_rest_shard_excludes_exactly_the_packages_of_the_other_shards() {
  let named = |selection: &'static str, flag: &str| -> Vec<&'static str> {
    let words: Vec<_> = selection.split(' ').collect();
    words.windows(2).filter(|pair| pair[0] == flag).map(|pair| pair[1]).collect()
  };
  let (rest, others): (Vec<_>, Vec<_>) = IGNORED_TEST_SHARDS.iter().partition(|(shard, _)| *shard == "rest");
  let packages: Vec<_> = others.iter().flat_map(|(_, selection)| named(selection, "-p")).collect();
  let unique: BTreeSet<_> = packages.iter().copied().collect();
  assert_eq!(unique.len(), packages.len(), "a package runs in two shards: {packages:?}");
  // A selector may be a glob, so two different selectors can still select the same package.
  let names: Vec<_> = packages.iter().map(|selector| selector.trim_matches('\'')).collect();
  for glob in &names {
    let Some((prefix, suffix)) = glob.split_once('*') else { continue };
    let twice: Vec<_> =
      names.iter().filter(|name| *name != glob && name.starts_with(prefix) && name.ends_with(suffix)).collect();
    assert!(twice.is_empty(), "{glob} also selects {twice:?} of another shard");
  }
  assert_eq!(rest.len(), 1);
  assert!(rest[0].1.starts_with("--workspace "));
  assert_eq!(named(rest[0].1, "--exclude").into_iter().collect::<BTreeSet<_>>(), unique);
}

#[test]
fn only_version_0_0_0_is_uninitialized() {
  assert!(is_uninitialized_version(0, 0, 0));
  for (major, minor, patch) in [(0, 0, 1), (0, 1, 0), (1, 0, 0), (0, 0, u64::MAX), (0, u64::MAX, 0), (u64::MAX, 0, 0)] {
    assert!(!is_uninitialized_version(major, minor, patch), "{major}.{minor}.{patch}");
  }
}
