// SPDX-License-Identifier: Apache-2.0
//! Pure automated-reviewer completion and zero-unresolved-thread gate for Draft Ready (#2174).

mod review_gate_input;
mod review_gate_verdict;
mod reviewer_check_state;

pub use review_gate_input::ReviewGateInput;
pub use review_gate_verdict::ReviewGateVerdict;
pub use reviewer_check_state::ReviewerCheckState;

/// Returns `true` when an automated reviewer has reached a terminal acceptable state
/// (`Success`, `Neutral`, or `Skipped`) so rate-limited or skipped reviews do not deadlock promotion.
pub fn reviewer_check_is_terminal_ok(state: ReviewerCheckState) -> bool {
  matches!(state, ReviewerCheckState::Success | ReviewerCheckState::Neutral | ReviewerCheckState::Skipped)
}

/// Evaluates whether a Draft PR satisfies the automated-reviewer completion and
/// zero-unresolved-thread gate.
///
/// Fails closed on invalid reviewer configuration, incomplete review-thread reads, any unresolved
/// review thread, any pending/failed reviewer, or fewer completed reviewers than required.
pub fn evaluate_review_gate(input: ReviewGateInput) -> ReviewGateVerdict {
  if !input.config_valid {
    ReviewGateVerdict::InvalidConfig
  } else if !input.threads_complete {
    ReviewGateVerdict::IncompleteThreads
  } else if input.unresolved_threads > 0 {
    ReviewGateVerdict::UnresolvedThreads
  } else if input.blocking_reviewers > 0 {
    ReviewGateVerdict::ReviewerBlocking
  } else if input.completed_reviewers < input.required_reviewers {
    ReviewGateVerdict::WaitingReviewers
  } else {
    ReviewGateVerdict::Ready
  }
}

/// Returns `true` iff `evaluate_review_gate(input)` yields `ReviewGateVerdict::Ready`.
pub fn review_gate_allows_promotion(input: ReviewGateInput) -> bool {
  matches!(evaluate_review_gate(input), ReviewGateVerdict::Ready)
}
