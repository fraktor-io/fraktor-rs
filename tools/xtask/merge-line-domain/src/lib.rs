// SPDX-License-Identifier: Apache-2.0
//! Pure merge-line queue eligibility, snapshot completeness, review-gate, and write-authorization
//! decisions (#746).
//!
//! Zero external dependencies, `#![no_std]`, and directly extractable to Lean 4 via Charon and
//! Aeneas. Unknown, unreadable, truncated, or head-mismatched evidence always fails closed and
//! never authorizes a write.
#![no_std]

mod check_rollup;
mod merge_state_status;
mod mergeable_state;
mod mode;
mod pull_decision;
mod pull_facts;
mod queue_removal;
mod review_gate_verdict;
mod review_status;
mod snapshot_evidence;
mod stage;
#[cfg(test)]
#[path = "lib_test.rs"]
mod tests;
mod unread_pull_action;

pub use check_rollup::CheckRollup;
pub use merge_state_status::MergeStateStatus;
pub use mergeable_state::MergeableState;
pub use mode::Mode;
pub use pull_decision::PullDecision;
pub use pull_facts::PullFacts;
pub use queue_removal::QueueRemoval;
pub use review_gate_verdict::ReviewGateVerdict;
pub use review_status::ReviewStatus;
pub use snapshot_evidence::SnapshotEvidence;
pub use stage::Stage;
pub use unread_pull_action::UnreadPullAction;

/// Grace period in seconds (15 minutes) allowing CodeRabbit to start a review on a fresh head.
pub const REVIEW_GRACE_SECS: u64 = 900;
/// Maximum waiting cap in seconds (60 minutes) before overriding an active review-bot wait.
pub const REVIEW_CAP_SECS: u64 = 3600;
/// Maximum number of green behind-main branches updated per Stage 1 run.
pub const UPDATE_LIMIT: usize = 2;

/// Returns `true` iff every completeness and consistency invariant of `evidence` holds.
///
/// Any unreadable response, head mismatch, page truncation (e.g. 100 received out of 108 total),
/// remaining `hasNextPage`, duplicate/missing ID, unconfirmed multi-page thread scan, or
/// incomplete label list fails closed (`false`).
pub const fn evidence_is_complete(evidence: SnapshotEvidence) -> bool {
  evidence.readable
    && evidence.head_matches_list
    && evidence.head_matches_commit
    && evidence.head_stable_across_pages
    && evidence.checks_received == evidence.checks_total
    && !evidence.checks_has_next_page
    && evidence.checks_ids_unique
    && evidence.threads_received == evidence.threads_total
    && !evidence.threads_has_next_page
    && evidence.threads_ids_unique
    && evidence.threads_confirmed
    && evidence.labels_complete
}

const fn coderabbit_is_waiting(elapsed_secs: u64, coderabbit: ReviewStatus) -> bool {
  match coderabbit {
    | ReviewStatus::Pending | ReviewStatus::Failure => true,
    | ReviewStatus::Absent => elapsed_secs < REVIEW_GRACE_SECS,
    | ReviewStatus::Success => false,
  }
}

/// Evaluates whether the merge line should wait for CodeRabbit or Cursor Bugbot before arming.
///
/// - Waits for CodeRabbit when it is `Pending`, `Failure`, or `Absent` within `REVIEW_GRACE_SECS`
///   (15 minutes).
/// - Waits for Cursor Bugbot while `bugbot_running` is `true`.
/// - Once `elapsed_secs >= REVIEW_CAP_SECS` (60 minutes), returns `Override` instead of `Wait`.
pub const fn evaluate_review_gate(
  elapsed_secs: u64,
  coderabbit: ReviewStatus,
  bugbot_running: bool,
) -> ReviewGateVerdict {
  let wait_coderabbit = coderabbit_is_waiting(elapsed_secs, coderabbit);
  let wait_bugbot = bugbot_running;
  if !wait_coderabbit && !wait_bugbot {
    ReviewGateVerdict::Ready
  } else if elapsed_secs >= REVIEW_CAP_SECS {
    ReviewGateVerdict::Override { coderabbit: wait_coderabbit, bugbot: wait_bugbot }
  } else {
    ReviewGateVerdict::Wait { coderabbit: wait_coderabbit, bugbot: wait_bugbot }
  }
}

/// Returns `true` when the PR owner or a reviewer must act before the PR can advance.
pub const fn owner_must_act(
  checks: CheckRollup,
  unresolved_threads: u32,
  mergeable: MergeableState,
  hold_label: bool,
) -> bool {
  matches!(checks, CheckRollup::Failure)
    || unresolved_threads > 0
    || matches!(mergeable, MergeableState::Conflicting)
    || hold_label
}

const fn is_first_seen_after(first_seen: Option<u64>, event: u64) -> bool {
  match first_seen {
    | Some(seen) => seen > event,
    | None => false,
  }
}

/// Returns `true` unless the current head is proven not to be the head that the queue removed.
///
/// `first_seen` is when GitHub first saw the head commit, in Unix epoch seconds. The removed head
/// was on GitHub before its removal, so a head first seen after the removal is a new one (#2331).
/// An unknown time, or one in the same second as the removal, keeps the head ejected.
pub const fn is_head_ejected(removal: QueueRemoval, first_seen: Option<u64>) -> bool {
  match removal {
    | QueueRemoval::None => false,
    | QueueRemoval::Failed { at } => !is_first_seen_after(first_seen, at),
    | QueueRemoval::Hidden { before } => !is_first_seen_after(first_seen, before),
  }
}

/// Returns `true` when Stage 2 skips the PR because its current head was ejected with a failure.
pub const fn is_ejected(line_stage: Stage, ejected_head: bool) -> bool {
  matches!(line_stage, Stage::Parallel) && ejected_head
}

/// Returns `true` when the PR is skipped for owner action or Stage 2 ejection.
pub const fn is_skipped(
  line_stage: Stage,
  checks: CheckRollup,
  unresolved_threads: u32,
  mergeable: MergeableState,
  hold_label: bool,
  ejected_head: bool,
) -> bool {
  owner_must_act(checks, unresolved_threads, mergeable, hold_label) || is_ejected(line_stage, ejected_head)
}

/// Returns `true` when the PR is unskipped, has all required checks green, and is not queued.
pub const fn is_green(
  line_stage: Stage,
  checks: CheckRollup,
  unresolved_threads: u32,
  mergeable: MergeableState,
  hold_label: bool,
  ejected_head: bool,
  in_queue: bool,
) -> bool {
  !is_skipped(line_stage, checks, unresolved_threads, mergeable, hold_label, ejected_head)
    && matches!(checks, CheckRollup::Success)
    && !in_queue
}

/// Returns `true` when GitHub mergeability, merge state, and stage base requirements are met.
pub const fn is_ready(
  line_stage: Stage,
  contains_main: bool,
  mergeable: MergeableState,
  merge_state: MergeStateStatus,
) -> bool {
  (contains_main || matches!(line_stage, Stage::Parallel))
    && matches!(mergeable, MergeableState::Mergeable)
    && merge_state.is_ready()
}

/// Pure per-PR decision from snapshot completeness evidence and normalized PR facts.
///
/// Fails closed with `PullDecision::none()` whenever `evidence` is incomplete or Stage 1 sees any
/// PR in the merge queue.
pub const fn decide_pull(evidence: SnapshotEvidence, facts: PullFacts) -> PullDecision {
  if !evidence_is_complete(evidence) {
    return PullDecision::none();
  }
  if matches!(facts.stage, Stage::Serial) && facts.any_in_queue {
    return PullDecision::none();
  }
  let green = is_green(
    facts.stage,
    facts.checks,
    facts.unresolved_threads,
    facts.mergeable,
    facts.hold_label,
    facts.ejected_head,
    facts.in_queue,
  );
  let ready = green && is_ready(facts.stage, facts.contains_main, facts.mergeable, facts.merge_state);
  let eligible = ready && (!facts.review_waiting || facts.auto_merge);
  let should_arm = ready && !facts.review_waiting && !facts.auto_merge;
  let should_update_branch = matches!(facts.stage, Stage::Serial) && green && !facts.contains_main;
  let should_label_ejected = matches!(facts.stage, Stage::Parallel) && facts.ejected_head && !facts.ejected_label;
  let should_unlabel_ejected = matches!(facts.stage, Stage::Parallel) && !facts.ejected_head && facts.ejected_label;
  let should_comment_conflict = matches!(facts.stage, Stage::Parallel)
    && matches!(facts.mergeable, MergeableState::Conflicting)
    && !facts.conflict_noted;
  PullDecision {
    eligible,
    should_arm,
    should_update_branch,
    should_label_ejected,
    should_unlabel_ejected,
    should_comment_conflict,
  }
}

/// Final write-authorization gate for arming auto-merge (enqueueing a PR head).
///
/// Requires `Mode::Act`, complete snapshot evidence, a `should_arm` verdict from `decide_pull`,
/// and successful head revalidation immediately before writing.
pub const fn authorize_enqueue(
  run_mode: Mode,
  evidence: SnapshotEvidence,
  facts: PullFacts,
  head_revalidated: bool,
) -> bool {
  if !matches!(run_mode, Mode::Act) || !head_revalidated {
    return false;
  }
  decide_pull(evidence, facts).should_arm
}

/// Final write-authorization gate for any non-enqueue GitHub mutation (update-branch, label,
/// unlabel, conflict comment).
pub const fn authorize_write(
  run_mode: Mode,
  evidence: SnapshotEvidence,
  action_requested: bool,
  head_revalidated: bool,
) -> bool {
  matches!(run_mode, Mode::Act) && evidence_is_complete(evidence) && action_requested && head_revalidated
}

/// Decides whether an unreadable pull request stops the pass or is left out so the remaining
/// readable pull requests can continue (#2289).
///
/// - In `Stage::Serial`, the pass stops because only the first PR in the order may move and the
///   order position of an unreadable PR is unknown.
/// - In `Stage::Parallel`, the unreadable PR is left out of `pulls` while the pass continues,
///   preserving `listed_in_queue` in `count_as_queued` so queued-PR accounting stays intact.
pub const fn decide_unread_pull(line_stage: Stage, listed_in_queue: bool) -> UnreadPullAction {
  match line_stage {
    | Stage::Serial => UnreadPullAction::StopPass,
    | Stage::Parallel => UnreadPullAction::LeaveOut { count_as_queued: listed_in_queue },
  }
}
