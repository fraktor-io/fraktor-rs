// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `fraktor-edge-domain`.

use fraktor_edge_domain::{
  session::{EdgeSessionError, EdgeSessionEvent, EdgeSessionState, EdgeSessionTransition},
  EdgeCreditBudget, EdgeProfile,
};

#[test]
fn session_transition_walks_full_lifecycle() {
  let s1 = EdgeSessionTransition::next_state(EdgeSessionState::Disconnected, EdgeSessionEvent::ConnectRequested);
  assert_eq!(s1, Ok(EdgeSessionState::Connecting));

  let s2 = EdgeSessionTransition::next_state(EdgeSessionState::Connecting, EdgeSessionEvent::LinkOpened);
  assert_eq!(s2, Ok(EdgeSessionState::Handshaking));

  let s3 = EdgeSessionTransition::next_state(EdgeSessionState::Handshaking, EdgeSessionEvent::HandshakeAccepted);
  assert_eq!(s3, Ok(EdgeSessionState::Active));

  let s4 = EdgeSessionTransition::next_state(EdgeSessionState::Active, EdgeSessionEvent::LinkClosed);
  assert_eq!(s4, Ok(EdgeSessionState::Reconnecting));

  let s5 = EdgeSessionTransition::next_state(EdgeSessionState::Reconnecting, EdgeSessionEvent::BackoffElapsed);
  assert_eq!(s5, Ok(EdgeSessionState::Connecting));

  let rejected = EdgeSessionTransition::next_state(EdgeSessionState::Handshaking, EdgeSessionEvent::HandshakeRejected);
  assert_eq!(rejected, Ok(EdgeSessionState::Disconnected));
}

#[test]
fn session_transition_rejects_invalid_pairs() {
  let err = EdgeSessionTransition::next_state(EdgeSessionState::Disconnected, EdgeSessionEvent::HandshakeAccepted);
  assert_eq!(
    err,
    Err(EdgeSessionError::InvalidTransition {
      state: EdgeSessionState::Disconnected,
      event: EdgeSessionEvent::HandshakeAccepted,
    })
  );
  assert_eq!(
    EdgeSessionTransition::next_state(EdgeSessionState::Active, EdgeSessionEvent::ConnectRequested),
    Err(EdgeSessionError::InvalidTransition {
      state: EdgeSessionState::Active,
      event: EdgeSessionEvent::ConnectRequested,
    })
  );
}

#[test]
fn credit_budget_enforces_bounds_and_saturation() {
  let mut budget = EdgeCreditBudget::new(8, 20);
  assert_eq!(budget.capacity(), 8);
  assert_eq!(budget.available(), 8);
  assert!(budget.can_send(8));
  assert!(!budget.can_send(9));

  assert!(budget.try_consume(5));
  assert_eq!(budget.available(), 3);
  assert!(!budget.try_consume(4));
  assert_eq!(budget.available(), 3);

  budget.replenish(u16::MAX);
  assert_eq!(budget.available(), 8);
}

#[test]
fn edge_profiles_expose_constrained_and_standard_defaults() {
  let constrained = EdgeProfile::constrained();
  assert_eq!(constrained.max_frame_bytes(), 2048);
  assert_eq!(constrained.initial_credits(), 8);
  assert_eq!(constrained.max_outbound_queue(), 8);
  assert_eq!(constrained.empty_credit_budget(), EdgeCreditBudget::new(8, 0));

  let standard = EdgeProfile::standard();
  assert_eq!(standard.max_frame_bytes(), 16384);
  assert_eq!(standard.initial_credits(), 64);
  assert_eq!(standard.max_outbound_queue(), 64);
  assert_eq!(standard.empty_credit_budget(), EdgeCreditBudget::new(64, 0));
}
