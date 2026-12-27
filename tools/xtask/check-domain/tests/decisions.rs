// SPDX-License-Identifier: Apache-2.0
use check_domain::{
  bench_report::{judge_resource, ResourceEntry, ResourceVerdict, FIGURES},
  bind, cache_write_allowed, inventory_parity,
  merge_group_gate::{
    ci_itf_mbt_runs, ci_quint_runs, downstream_workflow_run_triggered, fraktor_ci_gate, issue_action, job_passed,
    merge_group_tests_run, nextest_shards_complete, recovers, reports_cause, reports_job, reports_run, runs_after,
    runs_after_all, starts_after_reopening, DownstreamWorkflow, FraktorGateInput, GateVerdict, IssueAction, JobOutcome,
    JobPart, RunOrder, TriggerEvent,
  },
  release, Attempt, CheckPlan, CommitSha, EventKind, InventoryComparison, LaneAssignment, Platform, Presence, Run,
  Status,
};

#[test]
fn rejects_lost_ignore() {
  assert_eq!(inventory_parity(Presence::Ignored, Presence::Selected), InventoryComparison::IgnoredMismatch);
}

#[test]
fn plan_is_an_exact_partition() {
  let mut all = 0;
  for lane in [LaneAssignment::Tests, LaneAssignment::Lints, LaneAssignment::Tools] {
    let steps: Vec<_> = CheckPlan::REQUIRED.into_iter().filter(|s| CheckPlan::lane(*s) == lane).collect();
    assert!(CheckPlan::complete(lane, &steps));
    all += steps.len();
    for i in 0..steps.len() {
      let mut v = steps.clone();
      v.remove(i);
      assert!(!CheckPlan::complete(lane, &v));
      v.push(v[0]);
      assert!(!CheckPlan::complete(lane, &v));
    }
  }
  assert_eq!(all, 24);
}
#[test]
fn unsupported_platform_has_no_download() {
  assert!(release(Platform::Unsupported).is_none());
  for p in [Platform::Darwin, Platform::LinuxArm64, Platform::LinuxX64] {
    assert_eq!(release(p).unwrap().sha256.len(), 64);
  }
}
#[test]
fn only_main_push_or_schedule_writes_cache() {
  for event in
    [EventKind::Dispatch, EventKind::MergeGroup, EventKind::Push, EventKind::PullRequest, EventKind::Schedule]
  {
    assert!(!cache_write_allowed(event, false));
    assert_eq!(cache_write_allowed(event, true), matches!(event, EventKind::Push | EventKind::Schedule));
  }
}

#[test]
fn a_receipt_binds_only_to_a_run_of_its_own_event() {
  let run = |event| Run { event, attempt: Attempt(1), sha: CommitSha(7, 7), id: 321 };
  let events =
    [EventKind::Dispatch, EventKind::MergeGroup, EventKind::Push, EventKind::PullRequest, EventKind::Schedule];
  for expected in events {
    for actual in events {
      let bound = bind(run(expected), run(actual), Status::Pass);
      assert_eq!(bound, if expected == actual { Status::Pass } else { Status::Stale }, "{expected:?} {actual:?}");
    }
  }
}

#[test]
fn merge_group_tests_run_on_every_merge_group_that_is_not_docs_only() {
  let events = [
    TriggerEvent::PullRequest,
    TriggerEvent::MergeGroup,
    TriggerEvent::PushMain,
    TriggerEvent::WorkflowDispatch,
    TriggerEvent::Schedule,
  ];
  for event in events {
    for docs_only in [false, true] {
      let expected = event == TriggerEvent::MergeGroup && !docs_only;
      assert_eq!(merge_group_tests_run(event, docs_only), expected, "{event:?} docs_only={docs_only}");
    }
  }
}

#[test]
fn nextest_shards_complete_requires_both_shards_and_full_accounting() {
  let outcomes = [JobOutcome::Success, JobOutcome::Failure, JobOutcome::Cancelled, JobOutcome::Skipped];
  for s1 in outcomes {
    for s2 in outcomes {
      for accounted in [false, true] {
        let expected = s1 == JobOutcome::Success && s2 == JobOutcome::Success && accounted;
        assert_eq!(nextest_shards_complete(s1, s2, accounted), expected, "{s1:?} {s2:?} {accounted}");
      }
    }
  }
}

#[test]
fn fraktor_ci_gate_enforces_two_stage_merge_group_and_docs_only_contracts() {
  let base_mg = FraktorGateInput {
    event:                        TriggerEvent::MergeGroup,
    docs_only:                    false,
    draft:                        false,
    ci_result:                    JobOutcome::Success,
    check_result:                 JobOutcome::Skipped,
    fast_gates_result:            JobOutcome::Success,
    docs_check_result:            JobOutcome::Skipped,
    full_check:                   false,
    itf_mbt_ran:                  false,
    quint_pr_checks_needed:       false,
    quint_pr_checks_ran:          false,
    merge_group_preflight_result: JobOutcome::Success,
    merge_group_tests_result:     JobOutcome::Success,
  };
  assert_eq!(fraktor_ci_gate(base_mg), GateVerdict::Pass);
  for bad in [JobOutcome::Failure, JobOutcome::Cancelled, JobOutcome::Skipped] {
    assert_eq!(fraktor_ci_gate(FraktorGateInput { ci_result: bad, ..base_mg }), GateVerdict::Fail);
    assert_eq!(fraktor_ci_gate(FraktorGateInput { fast_gates_result: bad, ..base_mg }), GateVerdict::Fail);
    assert_eq!(fraktor_ci_gate(FraktorGateInput { merge_group_preflight_result: bad, ..base_mg }), GateVerdict::Fail);
    assert_eq!(fraktor_ci_gate(FraktorGateInput { merge_group_tests_result: bad, ..base_mg }), GateVerdict::Fail);
  }
  let docs_mg = FraktorGateInput {
    docs_only: true,
    fast_gates_result: JobOutcome::Skipped,
    merge_group_preflight_result: JobOutcome::Skipped,
    merge_group_tests_result: JobOutcome::Skipped,
    docs_check_result: JobOutcome::Success,
    ..base_mg
  };
  assert_eq!(fraktor_ci_gate(docs_mg), GateVerdict::Pass);
  assert_eq!(
    fraktor_ci_gate(FraktorGateInput { docs_check_result: JobOutcome::Skipped, ..docs_mg }),
    GateVerdict::Fail
  );
}

#[test]
fn pr_itf_mbt_cutover_replaces_pr_quint_and_requires_itf_mbt_ran() {
  assert!(!ci_quint_runs(TriggerEvent::PullRequest, false));
  assert!(!ci_quint_runs(TriggerEvent::PullRequest, true));
  assert!(!ci_quint_runs(TriggerEvent::MergeGroup, false));
  assert!(!ci_quint_runs(TriggerEvent::PushMain, false));
  assert!(ci_quint_runs(TriggerEvent::Schedule, false));
  assert!(ci_quint_runs(TriggerEvent::WorkflowDispatch, true));
  assert!(!ci_quint_runs(TriggerEvent::WorkflowDispatch, false));

  assert!(ci_itf_mbt_runs(TriggerEvent::PullRequest, false, false));
  assert!(!ci_itf_mbt_runs(TriggerEvent::PullRequest, true, false));
  assert!(!ci_itf_mbt_runs(TriggerEvent::PullRequest, false, true));
  assert!(!ci_itf_mbt_runs(TriggerEvent::MergeGroup, false, false));
  assert!(!ci_itf_mbt_runs(TriggerEvent::PushMain, false, false));
  assert!(!ci_itf_mbt_runs(TriggerEvent::Schedule, false, false));
  assert!(!ci_itf_mbt_runs(TriggerEvent::WorkflowDispatch, false, false));

  let base_pr = FraktorGateInput {
    event:                        TriggerEvent::PullRequest,
    docs_only:                    false,
    draft:                        false,
    ci_result:                    JobOutcome::Success,
    check_result:                 JobOutcome::Success,
    fast_gates_result:            JobOutcome::Success,
    docs_check_result:            JobOutcome::Skipped,
    full_check:                   true,
    itf_mbt_ran:                  false,
    quint_pr_checks_needed:       false,
    quint_pr_checks_ran:          false,
    merge_group_preflight_result: JobOutcome::Skipped,
    merge_group_tests_result:     JobOutcome::Skipped,
  };
  assert_eq!(fraktor_ci_gate(base_pr), GateVerdict::Fail);
  let pr_ok = FraktorGateInput { itf_mbt_ran: true, ..base_pr };
  assert_eq!(fraktor_ci_gate(pr_ok), GateVerdict::Pass);
  assert_eq!(
    fraktor_ci_gate(FraktorGateInput { quint_pr_checks_needed: true, quint_pr_checks_ran: false, ..pr_ok }),
    GateVerdict::Fail
  );
  assert_eq!(
    fraktor_ci_gate(FraktorGateInput { quint_pr_checks_needed: true, quint_pr_checks_ran: true, ..pr_ok }),
    GateVerdict::Pass
  );
  assert_eq!(fraktor_ci_gate(FraktorGateInput { full_check: false, ..pr_ok }), GateVerdict::Fail);
  for bad in [JobOutcome::Failure, JobOutcome::Cancelled, JobOutcome::Skipped] {
    assert_eq!(fraktor_ci_gate(FraktorGateInput { ci_result: bad, ..pr_ok }), GateVerdict::Fail);
    assert_eq!(fraktor_ci_gate(FraktorGateInput { check_result: bad, ..pr_ok }), GateVerdict::Fail);
    assert_eq!(fraktor_ci_gate(FraktorGateInput { fast_gates_result: bad, ..pr_ok }), GateVerdict::Fail);
  }
  for non_pr in [TriggerEvent::PushMain, TriggerEvent::WorkflowDispatch, TriggerEvent::Schedule] {
    assert_eq!(fraktor_ci_gate(FraktorGateInput { event: non_pr, ..pr_ok }), GateVerdict::Fail);
  }
  assert_eq!(
    fraktor_ci_gate(FraktorGateInput {
      event: TriggerEvent::MergeGroup,
      merge_group_preflight_result: JobOutcome::Skipped,
      merge_group_tests_result: JobOutcome::Success,
      ..pr_ok
    }),
    GateVerdict::Fail
  );
}

/// Main Smoke runs on a push to `main`; its failures reached nobody (#2219).
#[test]
fn a_failed_run_of_main_is_reported_once_per_cause() {
  assert!(downstream_workflow_run_triggered(DownstreamWorkflow::QuintNet, TriggerEvent::PushMain));
  assert!(!downstream_workflow_run_triggered(DownstreamWorkflow::QuintNet, TriggerEvent::PullRequest));
  assert!(reports_job(true, false, true), "a lane of its own");
  assert!(reports_job(true, true, false), "check failed by itself");
  assert!(!reports_job(true, true, true), "check only repeats check-tests");
  assert!(!reports_job(false, false, false), "a passed job");
  assert!(reports_run(true, false), "no job explains the failed run");
  assert!(!reports_run(true, true) && !reports_run(false, false));
  assert_eq!(issue_action(false, false), IssueAction::Open);
  assert_eq!(issue_action(false, true), IssueAction::Comment);
  assert_eq!([issue_action(true, false), issue_action(true, true)], [IssueAction::Skip; 2]);
}

/// A cancelled run is no failure, but GitHub ends a run whose job exceeded its limit the same way (#2235).
#[test]
fn only_a_failure_or_a_timeout_is_reported() {
  use JobOutcome::{Cancelled, Failure, Skipped, Success};
  assert_eq!([Failure, Cancelled, Success, Skipped].map(|run| reports_cause(run, false)), [true, false, false, false]);
  assert_eq!([Failure, Cancelled, Success, Skipped].map(|run| reports_cause(run, true)), [true, true, false, false]);
}

#[test]
fn only_a_newer_green_run_of_the_job_recovers_it() {
  let order = |created, started, id, attempt| RunOrder { created, started, id, attempt };
  let failed = order(100, 200, 7, 2);
  assert!(runs_after(order(201, 201, 1, 1), failed), "a new run");
  assert!(runs_after(order(100, 300, 7, 3), failed), "a later attempt of the failed run");
  assert!(!runs_after(order(150, 150, 8, 1), failed), "created between the first attempt and the failed rerun");
  assert!(!runs_after(order(150, 300, 8, 2), failed), "a rerun of a run from before the failure");
  assert!(!runs_after(order(200, 200, 8, 1), failed), "in the same second");
  assert!(!runs_after(order(100, 100, 7, 1), failed) && !runs_after(failed, failed));
  assert!(runs_after_all(order(201, 201, 8, 1), &[failed, order(1, 1, 1, 1)]));
  assert!(!runs_after_all(order(201, 201, 8, 1), &[order(1, 1, 1, 1), order(1, 300, 2, 2)]));
  let green = order(100, 300, 7, 3);
  assert!(starts_after_reopening(green, None) && starts_after_reopening(green, Some(299)));
  assert!(!starts_after_reopening(green, Some(300)));
  assert!(recovers(JobOutcome::Success, true, true, true, true));
  assert!(!recovers(JobOutcome::Failure, true, true, true, true));
  assert!(!recovers(JobOutcome::Success, false, true, true, true), "the job was skipped");
  assert!(!recovers(JobOutcome::Success, true, false, true, true), "another workflow");
  assert!(!recovers(JobOutcome::Success, true, true, false, true), "an older run");
  assert!(!recovers(JobOutcome::Success, true, true, true, false), "a run from before the reopening");
}

#[test]
fn a_job_passed_when_every_part_that_ran_passed() {
  use JobOutcome::{Cancelled, Failure, Skipped, Success};
  let part = |same_cause, outcome| JobPart { same_cause, outcome };
  let own = |outcome| part(true, outcome);
  assert!(job_passed(false, &[own(Success), own(Skipped), part(false, Failure)]));
  assert!(!job_passed(false, &[]) && !job_passed(false, &[own(Skipped)]), "nothing ran");
  assert!(!job_passed(false, &[part(false, Success)]), "only another job ran");
  for broken in [Failure, Cancelled] {
    assert!(!job_passed(false, &[own(Success), own(broken)]) && !job_passed(false, &[own(broken), own(Success)]));
  }
  assert!(job_passed(true, &[part(false, Success), part(false, Skipped)]));
  assert!(!job_passed(true, &[own(Success), part(false, Failure)]) && !job_passed(true, &[part(false, Skipped)]));
}

/// An entry of the memory and CPU results is accepted only when all of it agrees (#3174).
#[test]
fn a_resource_entry_is_judged_at_its_boundaries() {
  let two = ResourceEntry {
    trials:          2,
    total:           2,
    ok:              2,
    ko:              0,
    ko_share_agrees: true,
    rate_metric:     true,
    has_rate:        true,
    unit_agrees:     true,
    figures:         FIGURES,
    has_deviation:   true,
  };
  let one = ResourceEntry { ok: 1, ko: 1, has_deviation: false, ..two };
  let none = ResourceEntry { ok: 0, ko: 2, has_rate: false, figures: 0, has_deviation: false, ..two };
  let unrated = ResourceEntry { rate_metric: false, has_rate: false, ..two };
  for entry in [two, one, none, unrated] {
    assert_eq!(judge_resource(entry), ResourceVerdict::Usable, "{entry:?}");
  }
  for (entry, verdict) in [
    (ResourceEntry { trials: 0, total: 0, ..none }, ResourceVerdict::TrialCounts),
    (ResourceEntry { trials: 3, ..two }, ResourceVerdict::TrialCounts),
    (ResourceEntry { ko: 1, ..two }, ResourceVerdict::TrialCounts),
    (ResourceEntry { ko: 0, ..one }, ResourceVerdict::TrialCounts),
    // The sum of the counts wraps around to the total.
    (ResourceEntry { ok: usize::MAX, ko: 3, ..two }, ResourceVerdict::TrialCounts),
    (ResourceEntry { ko_share_agrees: false, ..two }, ResourceVerdict::KoShare),
    (ResourceEntry { has_rate: false, ..two }, ResourceVerdict::Rate),
    (ResourceEntry { has_rate: true, ..none }, ResourceVerdict::Rate),
    (ResourceEntry { has_rate: true, ..unrated }, ResourceVerdict::Rate),
    (ResourceEntry { unit_agrees: false, ..two }, ResourceVerdict::Unit),
    (ResourceEntry { figures: FIGURES - 1, ..one }, ResourceVerdict::Figures),
    (ResourceEntry { figures: 1, ..none }, ResourceVerdict::Figures),
    (ResourceEntry { has_deviation: false, ..two }, ResourceVerdict::Figures),
    (ResourceEntry { has_deviation: true, ..one }, ResourceVerdict::Figures),
  ] {
    assert_eq!(judge_resource(entry), verdict, "{entry:?}");
  }
}
