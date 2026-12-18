// SPDX-License-Identifier: Apache-2.0
use bypass_merge_domain::{
  first_not_green, guard, judge, next, plan, tally, Action, Batch, BatchError, BatchPlan, Check, Core, CoreChecks,
  DeferReason, Head, Hold, Live, Mergeable, Mode, OptionalCheck, Policy, PrSnapshot, PrState, QueueHead, QueueVerdict,
  Rejection, Tally, Threads, Verdict, MAX_TARGETS,
};

const GREEN: CoreChecks = CoreChecks {
  check_tests: Check::Success,
  check_lints: Check::Success,
  fast_gates: Check::Success,
  lean_gate: Check::Success,
  quint_gate: Check::Success,
  readiness: Check::Success,
};

const CLEAN: PrSnapshot = PrSnapshot {
  state: PrState::Open,
  draft: false,
  base_main: true,
  same_repo: true,
  head: Head::Pinned,
  mergeable: Mergeable::Yes,
  threads: Threads::Resolved,
  evidence_complete: true,
  any_failed: false,
  core: GREEN,
  quint_full: OptionalCheck::Absent,
  hold: Hold::None,
};

const ELIGIBLE: Policy = Policy { labelled_ci_or_bug: true, allow_non_ci: false };

const NOT_GREEN: [Check; 6] =
  [Check::Pending, Check::Failed, Check::Skipped, Check::Missing, Check::Untrusted, Check::Stale];

fn with_core(core: Core, check: Check) -> CoreChecks {
  let mut checks = GREEN;
  let slot = match core {
    | Core::CheckTests => &mut checks.check_tests,
    | Core::CheckLints => &mut checks.check_lints,
    | Core::FastGates => &mut checks.fast_gates,
    | Core::LeanGate => &mut checks.lean_gate,
    | Core::QuintGate => &mut checks.quint_gate,
    | Core::Readiness => &mut checks.readiness,
  };
  *slot = check;
  checks
}

const CORES: [Core; 6] =
  [Core::CheckTests, Core::CheckLints, Core::FastGates, Core::LeanGate, Core::QuintGate, Core::Readiness];

#[test]
fn clean_snapshot_is_admitted() {
  assert_eq!(judge(&CLEAN, &ELIGIBLE), Verdict::Admit);
  assert_eq!(judge(&CLEAN, &Policy { labelled_ci_or_bug: false, allow_non_ci: true }), Verdict::Admit);
  assert_eq!(judge(&PrSnapshot { hold: Hold::Ours, ..CLEAN }, &ELIGIBLE), Verdict::Admit);
}

#[test]
fn each_violated_fact_names_its_rejection() {
  let cases: [(&str, PrSnapshot, Rejection); 14] = [
    ("closed", PrSnapshot { state: PrState::Closed, ..CLEAN }, Rejection::NotOpen),
    ("draft", PrSnapshot { draft: true, ..CLEAN }, Rejection::Draft),
    ("base not main", PrSnapshot { base_main: false, ..CLEAN }, Rejection::WrongBase),
    ("fork", PrSnapshot { same_repo: false, ..CLEAN }, Rejection::Fork),
    ("head moved", PrSnapshot { head: Head::Moved, ..CLEAN }, Rejection::HeadMoved),
    ("conflicting", PrSnapshot { mergeable: Mergeable::Conflicting, ..CLEAN }, Rejection::Conflict),
    ("mergeability unknown", PrSnapshot { mergeable: Mergeable::Unknown, ..CLEAN }, Rejection::MergeabilityUnknown),
    ("unresolved threads", PrSnapshot { threads: Threads::Unresolved, ..CLEAN }, Rejection::ThreadsUnresolved),
    ("truncated threads", PrSnapshot { threads: Threads::Incomplete, ..CLEAN }, Rejection::EvidenceIncomplete),
    ("incomplete evidence", PrSnapshot { evidence_complete: false, ..CLEAN }, Rejection::EvidenceIncomplete),
    ("failed context", PrSnapshot { any_failed: true, ..CLEAN }, Rejection::CheckFailed),
    ("full quint pending", PrSnapshot { quint_full: OptionalCheck::Pending, ..CLEAN }, Rejection::QuintFullNotGreen),
    ("full quint failed", PrSnapshot { quint_full: OptionalCheck::Failed, ..CLEAN }, Rejection::QuintFullNotGreen),
    ("foreign hold", PrSnapshot { hold: Hold::Foreign, ..CLEAN }, Rejection::Held),
  ];
  for (name, facts, reason) in cases {
    assert_eq!(judge(&facts, &ELIGIBLE), Verdict::Reject(reason), "{name}");
  }
}

#[test]
fn ineligible_policy_rejects() {
  let policy = Policy { labelled_ci_or_bug: false, allow_non_ci: false };
  assert_eq!(judge(&CLEAN, &policy), Verdict::Reject(Rejection::NotEligible));
}

#[test]
fn every_non_success_core_check_rejects_with_its_name() {
  for core in CORES {
    for check in NOT_GREEN {
      let facts = PrSnapshot { core: with_core(core, check), ..CLEAN };
      assert_eq!(first_not_green(&facts.core), Some(core), "{core:?} {check:?}");
      assert_eq!(judge(&facts, &ELIGIBLE), Verdict::Reject(Rejection::CoreNotGreen(core)), "{core:?} {check:?}");
    }
  }
  assert_eq!(first_not_green(&GREEN), None);
}

#[test]
fn draft_era_gate_results_never_count_as_green() {
  for check in [Check::Stale, Check::Untrusted] {
    let facts = PrSnapshot { core: with_core(Core::LeanGate, check), ..CLEAN };
    assert_ne!(judge(&facts, &ELIGIBLE), Verdict::Admit, "{check:?}");
  }
}

#[test]
fn first_not_green_reports_the_first_in_order() {
  let core = CoreChecks { fast_gates: Check::Missing, readiness: Check::Stale, ..GREEN };
  assert_eq!(first_not_green(&core), Some(Core::FastGates));
}

#[test]
fn optional_full_quint_admits_when_green_skipped_or_absent() {
  for quint_full in [OptionalCheck::Success, OptionalCheck::Skipped, OptionalCheck::Absent] {
    assert_eq!(judge(&PrSnapshot { quint_full, ..CLEAN }, &ELIGIBLE), Verdict::Admit, "{quint_full:?}");
  }
}

#[test]
fn merged_pull_request_is_already_merged_whatever_else_holds() {
  let messy = PrSnapshot {
    state: PrState::Merged,
    draft: true,
    head: Head::Moved,
    evidence_complete: false,
    hold: Hold::Foreign,
    core: with_core(Core::Readiness, Check::Missing),
    ..CLEAN
  };
  let ineligible = Policy { labelled_ci_or_bug: false, allow_non_ci: false };
  assert_eq!(judge(&messy, &ineligible), Verdict::AlreadyMerged);
}

#[test]
fn queue_guard_table() {
  let cases = [
    (QueueHead::Empty, false, QueueVerdict::Clear),
    (QueueHead::Empty, true, QueueVerdict::Clear),
    (QueueHead::Building { elapsed_secs: 0 }, false, QueueVerdict::Clear),
    (QueueHead::Building { elapsed_secs: 599 }, false, QueueVerdict::Clear),
    (QueueHead::Building { elapsed_secs: 600 }, false, QueueVerdict::Defer(DeferReason::HeadInProgress)),
    (QueueHead::Building { elapsed_secs: u64::MAX }, false, QueueVerdict::Defer(DeferReason::HeadInProgress)),
    (QueueHead::Building { elapsed_secs: 600 }, true, QueueVerdict::Clear),
    (QueueHead::Landing, false, QueueVerdict::Defer(DeferReason::HeadLanding)),
    (QueueHead::Landing, true, QueueVerdict::Clear),
    (QueueHead::Unreadable, false, QueueVerdict::Defer(DeferReason::QueueUnreadable)),
    (QueueHead::Unreadable, true, QueueVerdict::Defer(DeferReason::QueueUnreadable)),
  ];
  for (head, force, expected) in cases {
    assert_eq!(guard(head, 600, force), expected, "{head:?} force={force}");
  }
}

#[test]
fn unreadable_queue_is_never_cleared_by_force() {
  for threshold in [0, 1, u64::MAX] {
    assert_eq!(guard(QueueHead::Unreadable, threshold, true), QueueVerdict::Defer(DeferReason::QueueUnreadable));
  }
}

fn fold(verdicts: &[Verdict]) -> Tally {
  verdicts.iter().fold(Tally::default(), |acc, verdict| tally(acc, *verdict))
}

#[test]
fn tally_aggregates_verdicts() {
  let reject = Verdict::Reject(Rejection::Draft);
  let cases: [(&[Verdict], Tally); 6] = [
    (&[], Tally { any_admitted: false, any_rejected: false }),
    (&[Verdict::AlreadyMerged, Verdict::AlreadyMerged], Tally { any_admitted: false, any_rejected: false }),
    (&[Verdict::Admit, Verdict::AlreadyMerged], Tally { any_admitted: true, any_rejected: false }),
    (&[Verdict::Admit, reject], Tally { any_admitted: true, any_rejected: true }),
    (&[reject, Verdict::Admit], Tally { any_admitted: true, any_rejected: true }),
    (&[Verdict::AlreadyMerged, reject], Tally { any_admitted: false, any_rejected: true }),
  ];
  for (verdicts, expected) in cases {
    assert_eq!(fold(verdicts), expected, "{verdicts:?}");
  }
}

#[test]
fn plan_table() {
  let admitted = Tally { any_admitted: true, any_rejected: false };
  let rejected = Tally { any_admitted: true, any_rejected: true };
  let merged = Tally { any_admitted: false, any_rejected: false };
  let deferred = QueueVerdict::Defer(DeferReason::HeadInProgress);
  let unreadable = QueueVerdict::Defer(DeferReason::QueueUnreadable);
  let cases = [
    (admitted, QueueVerdict::Clear, Mode::Execute, BatchPlan::Execute),
    (admitted, QueueVerdict::Clear, Mode::DryRun, BatchPlan::WouldMerge),
    (admitted, deferred, Mode::Execute, BatchPlan::Deferred),
    (admitted, unreadable, Mode::DryRun, BatchPlan::Deferred),
    (rejected, QueueVerdict::Clear, Mode::Execute, BatchPlan::Rejected),
    (rejected, deferred, Mode::DryRun, BatchPlan::Rejected),
    (merged, QueueVerdict::Clear, Mode::Execute, BatchPlan::NothingToDo),
    (merged, unreadable, Mode::Execute, BatchPlan::NothingToDo),
  ];
  for (tally, queue, mode, expected) in cases {
    assert_eq!(plan(tally, queue, mode), expected, "{tally:?} {queue:?} {mode:?}");
  }
}

#[test]
fn one_rejection_rejects_the_whole_batch() {
  let verdicts = [Verdict::Admit, Verdict::Admit, Verdict::Reject(Rejection::HeadMoved)];
  assert_eq!(plan(fold(&verdicts), QueueVerdict::Clear, Mode::Execute), BatchPlan::Rejected);
}

#[test]
fn partly_merged_batch_converges_on_redispatch() {
  let verdicts = [Verdict::AlreadyMerged, Verdict::Admit];
  assert_eq!(plan(fold(&verdicts), QueueVerdict::Clear, Mode::Execute), BatchPlan::Execute);
}

fn by_number(target: &(u64, &str)) -> u64 {
  target.0
}

#[test]
fn batch_is_non_empty_bounded_and_unique() {
  let none: [(u64, &str); 0] = [];
  assert_eq!(Batch::new(&none, by_number), Err(BatchError::Empty));
  let duplicate = [(1, "a"), (2, "b"), (1, "c")];
  assert_eq!(Batch::new(&duplicate, by_number), Err(BatchError::Duplicate));
  let too_many: Vec<(u64, &str)> = (0..=MAX_TARGETS as u64).map(|n| (n, "a")).collect();
  assert_eq!(Batch::new(&too_many, by_number), Err(BatchError::TooMany));
  let full: Vec<(u64, &str)> = (0..MAX_TARGETS as u64).map(|n| (n, "a")).collect();
  assert_eq!(Batch::new(&full, by_number).map(|batch| batch.as_slice().len()), Ok(MAX_TARGETS));
}

#[test]
fn batch_keeps_input_order() {
  let targets = [(7, "x"), (3, "y"), (9, "z")];
  let batch = Batch::new(&targets, by_number);
  assert_eq!(batch.as_ref().map(Batch::as_slice), Ok(&targets[..]));
}

const SETTLED: Live =
  Live { merged: false, admissible: true, hold: true, marker: true, armed: false, queued: false, line_busy: false };

#[test]
fn lifecycle_table() {
  let cases = [
    ("merged with marker", Live { merged: true, admissible: false, ..SETTLED }, Action::Release),
    ("merged without marker", Live { merged: true, marker: false, hold: false, ..SETTLED }, Action::Done),
    ("inadmissible claimed", Live { admissible: false, ..SETTLED }, Action::Release),
    ("inadmissible unclaimed", Live { admissible: false, hold: false, marker: false, ..SETTLED }, Action::Stop),
    ("admissible unclaimed", Live { hold: false, marker: false, ..SETTLED }, Action::Claim),
    ("stray marker", Live { hold: false, ..SETTLED }, Action::Release),
    ("foreign hold", Live { marker: false, ..SETTLED }, Action::Stop),
    ("armed", Live { armed: true, queued: true, line_busy: true, ..SETTLED }, Action::DisableAutoMerge),
    ("queued", Live { queued: true, line_busy: true, ..SETTLED }, Action::Dequeue),
    ("line busy", Live { line_busy: true, ..SETTLED }, Action::WaitLine),
    ("settled", SETTLED, Action::Merge),
  ];
  for (name, live, expected) in cases {
    assert_eq!(next(&live), expected, "{name}");
  }
}

fn every_live() -> impl Iterator<Item = Live> {
  (0u8..128).map(|bits| Live {
    merged: bits & 1 != 0,
    admissible: bits & 2 != 0,
    hold: bits & 4 != 0,
    marker: bits & 8 != 0,
    armed: bits & 16 != 0,
    queued: bits & 32 != 0,
    line_busy: bits & 64 != 0,
  })
}

#[test]
fn lifecycle_safety_over_every_state() {
  for live in every_live() {
    let action = next(&live);
    if action == Action::Merge {
      assert!(
        !live.merged && live.admissible && live.hold && live.marker && !live.armed && !live.queued && !live.line_busy,
        "{live:?}"
      );
    }
    if action == Action::Release {
      assert!(live.marker, "a hold without the marker is never released: {live:?}");
    }
    if action == Action::Claim {
      assert!(!live.merged && live.admissible && !live.hold && !live.marker, "{live:?}");
    }
    if live.merged {
      assert!(matches!(action, Action::Release | Action::Done), "{live:?}");
    } else if !live.admissible {
      assert!(matches!(action, Action::Release | Action::Stop), "{live:?}");
    }
  }
}

fn apply(action: Action, live: Live) -> Live {
  match action {
    | Action::Claim => Live { hold: true, marker: true, ..live },
    | Action::DisableAutoMerge => Live { armed: false, ..live },
    | Action::Dequeue => Live { queued: false, ..live },
    | Action::WaitLine => Live { line_busy: false, ..live },
    | Action::Merge => Live { merged: true, ..live },
    | Action::Release => Live { hold: false, marker: false, ..live },
    | Action::Stop | Action::Done => live,
  }
}

#[test]
fn lifecycle_terminates_when_each_action_takes_effect() {
  for start in every_live() {
    let mut live = start;
    let mut steps = 0;
    while !matches!(next(&live), Action::Stop | Action::Done) {
      live = apply(next(&live), live);
      steps += 1;
      assert!(steps <= 8, "{start:?} did not settle");
    }
  }
}
