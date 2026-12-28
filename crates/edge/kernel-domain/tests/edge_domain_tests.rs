// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `fraktor-edge-kernel-domain`.

use fraktor_edge_kernel_domain::{
  offline::{EdgeOfflinePolicy, EdgeOutboundDecision},
  sequence::{EdgeAskSequence, EdgeInboundSequence, EdgeSequence},
  session::{EdgeSessionError, EdgeSessionEvent, EdgeSessionState, EdgeSessionTransition},
  EdgeCreditBudget, EdgeProfile, EdgeReconnectBackoff,
};

const STATES: [EdgeSessionState; 5] = [
  EdgeSessionState::Disconnected,
  EdgeSessionState::Connecting,
  EdgeSessionState::Handshaking,
  EdgeSessionState::Active,
  EdgeSessionState::Reconnecting,
];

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
fn credit_budget_admissible_grant_and_reconnect_window_account_for_buffered_messages() {
  let budget = EdgeCreditBudget::new(8, 3);
  assert_eq!(budget.admissible_grant(10, 0), 5);
  assert_eq!(budget.admissible_grant(10, 2), 3);
  assert_eq!(budget.admissible_grant(2, 2), 2);
  assert_eq!(budget.admissible_grant(10, 5), 0);
  assert_eq!(budget.admissible_grant(10, 12), 0);

  assert_eq!(EdgeCreditBudget::reconnect_window(8, 0), 8);
  assert_eq!(EdgeCreditBudget::reconnect_window(8, 3), 5);
  assert_eq!(EdgeCreditBudget::reconnect_window(8, 8), 0);
  assert_eq!(EdgeCreditBudget::reconnect_window(8, 12), 0);
}

#[test]
fn edge_profiles_expose_constrained_and_standard_defaults() {
  let constrained = EdgeProfile::constrained();
  assert_eq!(constrained.max_frame_bytes(), 2048);
  assert_eq!(constrained.initial_credits(), 8);
  assert_eq!(constrained.max_outbound_queue(), 8);
  assert_eq!(constrained.max_offline_queue(), 8);
  assert_eq!(constrained.max_waiting_connections(), 4);
  assert_eq!(constrained.connect_timeout_millis(), 10_000);
  assert_eq!(constrained.reconnect_backoff(), EdgeReconnectBackoff::new(500, 30_000));
  assert_eq!(constrained.empty_credit_budget(), EdgeCreditBudget::new(8, 0));

  let standard = EdgeProfile::standard();
  assert_eq!(standard.max_frame_bytes(), 16384);
  assert_eq!(standard.initial_credits(), 64);
  assert_eq!(standard.max_outbound_queue(), 64);
  assert_eq!(standard.max_offline_queue(), 256);
  assert_eq!(standard.max_waiting_connections(), 16);
  assert_eq!(standard.connect_timeout_millis(), 10_000);
  assert_eq!(standard.reconnect_backoff(), EdgeReconnectBackoff::new(500, 30_000));
  assert_eq!(standard.empty_credit_budget(), EdgeCreditBudget::new(64, 0));
}

#[test]
fn a_connection_may_wait_only_while_a_place_is_free() {
  let profile = EdgeProfile::constrained();
  for (waiting, admitted) in [(0, true), (3, true), (4, false), (5, false)] {
    assert_eq!(profile.admits_connection(waiting), admitted, "{waiting} waiting");
  }
}

#[test]
fn sequence_order_survives_wrap_around() {
  let last = EdgeSequence::new(u32::MAX);
  let wrapped = last.successor();
  assert_eq!(wrapped.value(), 0);
  assert!(wrapped.is_newer_than(last));
  assert!(!last.is_newer_than(wrapped));
  assert!(!last.is_newer_than(last));

  let farthest_newer = EdgeSequence::new(0x7FFF_FFFF);
  assert!(farthest_newer.is_newer_than(EdgeSequence::new(0)));
  let opposite = EdgeSequence::new(0x8000_0000);
  assert!(!opposite.is_newer_than(EdgeSequence::new(0)));
  assert!(!EdgeSequence::new(0).is_newer_than(opposite));
}

#[test]
fn inbound_sequence_accepts_each_frame_once_and_in_order() {
  let mut inbound = EdgeInboundSequence::default();
  assert_eq!(inbound.last(), None);
  assert!(inbound.accept(EdgeSequence::new(5)));
  assert!(!inbound.admits(EdgeSequence::new(5)));
  for stale in [5, 4, 0] {
    assert!(!inbound.accept(EdgeSequence::new(stale)));
    assert_eq!(inbound.last(), Some(EdgeSequence::new(5)));
  }
  assert!(inbound.accept(EdgeSequence::new(9)));
  assert_eq!(inbound.last(), Some(EdgeSequence::new(9)));
}

#[test]
fn ask_sequence_tells_which_messages_have_left_the_queue() {
  let mut sequence = EdgeAskSequence::new();
  assert_eq!(sequence, EdgeAskSequence::default());
  assert_eq!((sequence.sent(0), sequence.sent(u64::MAX)), (0, 0));
  assert_eq!(sequence.evicted(0), None);

  assert_eq!([sequence.accept(), sequence.accept(), sequence.accept()], [0, 1, 2]);
  assert_eq!([0, 1, 3, 4, u64::MAX].map(|queued| sequence.sent(queued)), [3, 2, 0, 0, 0]);
  assert_eq!([0, 2, 3, 4].map(|queued| sequence.evicted(queued)), [Some(2), Some(0), None, None]);
}

#[test]
fn an_ended_ask_keeps_its_place_until_the_next_connection() {
  let mut sequence = EdgeAskSequence::new();
  for ended in [false, true] {
    assert!(sequence.expects_answer(0, 1, ended));
    assert!(!sequence.expects_answer(1, 1, ended), "the device has not got this ask");
    assert!(sequence.expects_answer(u64::MAX - 1, u64::MAX, ended));
    assert!(!sequence.expects_answer(u64::MAX, u64::MAX, ended));
  }

  sequence.begin_connection(2);
  assert!(sequence.expects_answer(1, 3, false), "a running ask can be answered over the next connection");
  assert!(!sequence.expects_answer(1, 3, true));
  assert!(sequence.expects_answer(2, 3, true), "this ask went out over the current connection");
}

#[test]
fn active_session_sends_or_refuses_and_never_queues() {
  let one = EdgeCreditBudget::new(8, 1);
  let none = EdgeCreditBudget::new(8, 0);
  for policy in [EdgeOfflinePolicy::DropNewest, EdgeOfflinePolicy::DropOldest] {
    let decide = |credits, queued| policy.decide(EdgeSessionState::Active, credits, queued, 8);
    assert_eq!(decide(one, 0), EdgeOutboundDecision::Send);
    assert_eq!(decide(none, 0), EdgeOutboundDecision::Backpressure);
    assert_eq!(decide(one, 1), EdgeOutboundDecision::Backpressure);
  }
}

#[test]
fn inactive_session_queues_up_to_the_capacity_and_then_follows_the_policy() {
  let credits = EdgeCreditBudget::new(8, 0);
  for state in STATES.into_iter().filter(|state| *state != EdgeSessionState::Active) {
    let newest = |queued, capacity| EdgeOfflinePolicy::DropNewest.decide(state, credits, queued, capacity);
    let oldest = |queued, capacity| EdgeOfflinePolicy::DropOldest.decide(state, credits, queued, capacity);
    assert_eq!(newest(7, 8), EdgeOutboundDecision::Queue);
    assert_eq!(oldest(7, 8), EdgeOutboundDecision::Queue);
    assert_eq!(newest(8, 8), EdgeOutboundDecision::DropNewest);
    assert_eq!(oldest(8, 8), EdgeOutboundDecision::EvictOldest);
    assert_eq!(oldest(0, 0), EdgeOutboundDecision::DropNewest);
  }
}

#[test]
fn reconnect_backoff_doubles_up_to_the_maximum_and_resets() {
  let mut backoff = EdgeReconnectBackoff::new(500, 1_500);
  let mut delays = Vec::new();
  for _ in 0..4 {
    delays.push(backoff.delay_millis());
    backoff.advance();
  }
  assert_eq!(delays, [500, 1_000, 1_500, 1_500]);
  backoff.reset();
  assert_eq!(backoff.delay_millis(), 500);

  let mut inverted = EdgeReconnectBackoff::new(u32::MAX, 1);
  inverted.advance();
  assert_eq!(inverted.delay_millis(), u32::MAX);
}

#[test]
fn deadline_event_is_always_a_permitted_transition() {
  for state in STATES {
    match state.deadline_event() {
      | Some(event) => assert!(EdgeSessionTransition::next_state(state, event).is_ok(), "{state:?} on {event:?}"),
      | None => assert!(matches!(state, EdgeSessionState::Disconnected | EdgeSessionState::Active)),
    }
  }
}
