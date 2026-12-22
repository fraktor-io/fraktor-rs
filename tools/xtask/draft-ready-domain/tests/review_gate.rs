// SPDX-License-Identifier: Apache-2.0
use draft_ready_domain::review_gate::{
  evaluate_review_gate, review_gate_allows_promotion, reviewer_check_is_terminal_ok, ReviewGateInput,
  ReviewGateVerdict, ReviewerCheckState,
};

#[test]
fn terminal_ok_accepts_success_neutral_and_skipped_and_rejects_others() {
  assert!(reviewer_check_is_terminal_ok(ReviewerCheckState::Success));
  assert!(reviewer_check_is_terminal_ok(ReviewerCheckState::Neutral));
  assert!(reviewer_check_is_terminal_ok(ReviewerCheckState::Skipped));
  assert!(!reviewer_check_is_terminal_ok(ReviewerCheckState::Absent));
  assert!(!reviewer_check_is_terminal_ok(ReviewerCheckState::Pending));
  assert!(!reviewer_check_is_terminal_ok(ReviewerCheckState::Failed));
}

#[test]
fn evaluate_review_gate_enforces_fail_closed_precedence() {
  let clean = ReviewGateInput {
    config_valid: true,
    required_reviewers: 2,
    completed_reviewers: 2,
    blocking_reviewers: 0,
    threads_complete: true,
    unresolved_threads: 0,
  };
  assert_eq!(evaluate_review_gate(clean), ReviewGateVerdict::Ready);
  assert!(review_gate_allows_promotion(clean));

  let zero_required = ReviewGateInput { required_reviewers: 0, completed_reviewers: 0, ..clean };
  assert_eq!(evaluate_review_gate(zero_required), ReviewGateVerdict::Ready);
  assert!(review_gate_allows_promotion(zero_required));

  let invalid_cfg = ReviewGateInput { config_valid: false, ..clean };
  assert_eq!(evaluate_review_gate(invalid_cfg), ReviewGateVerdict::InvalidConfig);
  assert!(!review_gate_allows_promotion(invalid_cfg));

  let incomplete_threads = ReviewGateInput { threads_complete: false, ..clean };
  assert_eq!(evaluate_review_gate(incomplete_threads), ReviewGateVerdict::IncompleteThreads);
  assert!(!review_gate_allows_promotion(incomplete_threads));

  let unresolved = ReviewGateInput { unresolved_threads: 1, ..clean };
  assert_eq!(evaluate_review_gate(unresolved), ReviewGateVerdict::UnresolvedThreads);
  assert!(!review_gate_allows_promotion(unresolved));

  let blocking = ReviewGateInput { blocking_reviewers: 1, ..clean };
  assert_eq!(evaluate_review_gate(blocking), ReviewGateVerdict::ReviewerBlocking);
  assert!(!review_gate_allows_promotion(blocking));

  let waiting = ReviewGateInput { completed_reviewers: 1, ..clean };
  assert_eq!(evaluate_review_gate(waiting), ReviewGateVerdict::WaitingReviewers);
  assert!(!review_gate_allows_promotion(waiting));
}
