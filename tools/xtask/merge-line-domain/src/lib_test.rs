// SPDX-License-Identifier: Apache-2.0
use crate::{
  authorize_enqueue, authorize_write, decide_pull, decide_unread_pull, evaluate_review_gate, evidence_is_complete,
  is_head_ejected, CheckRollup, MergeStateStatus, MergeableState, Mode, PullDecision, PullFacts, QueueRemoval,
  ReviewGateVerdict, ReviewStatus, SnapshotEvidence, Stage, UnreadPullAction, REVIEW_CAP_SECS, REVIEW_GRACE_SECS,
};

fn complete_evidence() -> SnapshotEvidence {
  SnapshotEvidence {
    readable: true,
    head_matches_list: true,
    head_matches_commit: true,
    head_stable_across_pages: true,
    checks_total: 108,
    checks_received: 108,
    checks_has_next_page: false,
    checks_ids_unique: true,
    threads_total: 101,
    threads_received: 101,
    threads_has_next_page: false,
    threads_ids_unique: true,
    threads_confirmed: true,
    labels_complete: true,
  }
}

fn ready_facts() -> PullFacts {
  PullFacts {
    stage: Stage::Parallel,
    checks: CheckRollup::Success,
    unresolved_threads: 0,
    mergeable: MergeableState::Mergeable,
    merge_state: MergeStateStatus::Clean,
    hold_label: false,
    contains_main: false,
    auto_merge: false,
    in_queue: false,
    any_in_queue: false,
    ejected_head: false,
    ejected_label: false,
    conflict_noted: false,
    review_waiting: false,
  }
}

#[test]
fn complete_ready_pr_authorizes_enqueue_only_in_act_with_revalidated_head() {
  let ev = complete_evidence();
  let facts = ready_facts();
  assert!(evidence_is_complete(ev));
  let decision = decide_pull(ev, facts);
  assert!(decision.eligible);
  assert!(decision.should_arm);
  assert!(authorize_enqueue(Mode::Act, ev, facts, true));
  assert!(!authorize_enqueue(Mode::Shadow, ev, facts, true));
  assert!(!authorize_enqueue(Mode::Act, ev, facts, false));
}

#[test]
fn incomplete_evidence_fails_closed_for_every_defect() {
  let base = complete_evidence();
  let defects = [
    SnapshotEvidence { readable: false, ..base },
    SnapshotEvidence { head_matches_list: false, ..base },
    SnapshotEvidence { head_matches_commit: false, ..base },
    SnapshotEvidence { head_stable_across_pages: false, ..base },
    SnapshotEvidence { checks_received: 100, ..base },
    SnapshotEvidence { checks_has_next_page: true, ..base },
    SnapshotEvidence { checks_ids_unique: false, ..base },
    SnapshotEvidence { threads_received: 100, ..base },
    SnapshotEvidence { threads_has_next_page: true, ..base },
    SnapshotEvidence { threads_ids_unique: false, ..base },
    SnapshotEvidence { threads_confirmed: false, ..base },
    SnapshotEvidence { labels_complete: false, ..base },
  ];
  for ev in defects {
    assert!(!evidence_is_complete(ev));
    assert_eq!(decide_pull(ev, ready_facts()), PullDecision::none());
    assert!(!authorize_enqueue(Mode::Act, ev, ready_facts(), true));
    assert!(!authorize_write(Mode::Act, ev, true, true));
  }
}

#[test]
fn blockers_and_duplicate_events_prevent_arming() {
  let ev = complete_evidence();
  let base = ready_facts();
  let blocked = [
    PullFacts { checks: CheckRollup::Failure, ..base },
    PullFacts { checks: CheckRollup::Pending, ..base },
    PullFacts { unresolved_threads: 1, ..base },
    PullFacts { mergeable: MergeableState::Conflicting, ..base },
    PullFacts { mergeable: MergeableState::Unknown, ..base },
    PullFacts { merge_state: MergeStateStatus::Blocked, ..base },
    PullFacts { merge_state: MergeStateStatus::Dirty, ..base },
    PullFacts { merge_state: MergeStateStatus::Behind, ..base },
    PullFacts { merge_state: MergeStateStatus::Unknown, ..base },
    PullFacts { hold_label: true, ..base },
    PullFacts { auto_merge: true, ..base },
    PullFacts { in_queue: true, ..base },
    PullFacts { ejected_head: true, ..base },
    PullFacts { review_waiting: true, ..base },
    PullFacts { stage: Stage::Serial, contains_main: false, ..base },
    PullFacts { stage: Stage::Serial, contains_main: true, any_in_queue: true, ..base },
  ];
  for facts in blocked {
    assert!(!decide_pull(ev, facts).should_arm, "{facts:?}");
    assert!(!authorize_enqueue(Mode::Act, ev, facts, true), "{facts:?}");
  }
}

#[test]
fn stage_2_idempotent_actions_clear_after_applied() {
  let ev = complete_evidence();
  let ejected = PullFacts { ejected_head: true, ejected_label: false, ..ready_facts() };
  assert!(decide_pull(ev, ejected).should_label_ejected);
  assert!(!decide_pull(ev, PullFacts { ejected_label: true, ..ejected }).should_label_ejected);

  let recovered = PullFacts { ejected_head: false, ejected_label: true, ..ready_facts() };
  assert!(decide_pull(ev, recovered).should_unlabel_ejected);
  assert!(!decide_pull(ev, PullFacts { ejected_label: false, ..recovered }).should_unlabel_ejected);

  let conflict = PullFacts { mergeable: MergeableState::Conflicting, conflict_noted: false, ..ready_facts() };
  assert!(decide_pull(ev, conflict).should_comment_conflict);
  assert!(!decide_pull(ev, PullFacts { conflict_noted: true, ..conflict }).should_comment_conflict);
}

#[test]
fn review_gate_grace_and_cap_boundaries() {
  assert_eq!(
    evaluate_review_gate(REVIEW_GRACE_SECS - 1, ReviewStatus::Absent, false),
    ReviewGateVerdict::Wait { coderabbit: true, bugbot: false }
  );
  assert_eq!(evaluate_review_gate(REVIEW_GRACE_SECS, ReviewStatus::Absent, false), ReviewGateVerdict::Ready);
  assert_eq!(
    evaluate_review_gate(REVIEW_CAP_SECS - 1, ReviewStatus::Pending, true),
    ReviewGateVerdict::Wait { coderabbit: true, bugbot: true }
  );
  assert_eq!(
    evaluate_review_gate(REVIEW_CAP_SECS, ReviewStatus::Pending, true),
    ReviewGateVerdict::Override { coderabbit: true, bugbot: true }
  );
  assert_eq!(evaluate_review_gate(10, ReviewStatus::Success, false), ReviewGateVerdict::Ready);
}

#[test]
fn only_a_head_first_seen_after_the_removal_is_released() {
  assert!(!is_head_ejected(QueueRemoval::None, None));
  for removal in [QueueRemoval::Failed { at: 100 }, QueueRemoval::Hidden { before: 100 }] {
    assert!(is_head_ejected(removal, None), "{removal:?}");
    assert!(is_head_ejected(removal, Some(99)), "{removal:?}");
    assert!(is_head_ejected(removal, Some(100)), "{removal:?}");
    assert!(!is_head_ejected(removal, Some(101)), "{removal:?}");
  }
}

#[test]
fn unread_pull_stops_serial_and_leaves_out_parallel() {
  assert_eq!(decide_unread_pull(Stage::Serial, false), UnreadPullAction::StopPass);
  assert_eq!(decide_unread_pull(Stage::Serial, true), UnreadPullAction::StopPass);
  assert_eq!(decide_unread_pull(Stage::Parallel, false), UnreadPullAction::LeaveOut { count_as_queued: false });
  assert_eq!(decide_unread_pull(Stage::Parallel, true), UnreadPullAction::LeaveOut { count_as_queued: true });
}
