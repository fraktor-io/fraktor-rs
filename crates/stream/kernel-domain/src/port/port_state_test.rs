// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use crate::port::transitions::PortTransition;
use crate::port::{PortEvent, PortPhase, PortProtocolError, PortState};

fn outlet_with_demand() -> PortState {
  PortState::new().pull_in().unwrap().state.deliver_pull().unwrap()
}

#[test]
fn delivered_pull_allows_one_push_and_push_delivery_allows_the_next_pull() {
  let open = PortState::default();
  assert_eq!(open.phase, PortPhase::InReady);
  assert_eq!(open.decode_event(), PortEvent::NoEvent);

  let pull = open.pull_in().unwrap();
  assert!(pull.enqueue);
  assert!(!pull.closed_port);
  assert_eq!(pull.state.phase, PortPhase::Pulling);
  assert_eq!(pull.state.decode_event(), PortEvent::Pull);
  let ready = pull.state.deliver_pull().unwrap();
  assert_eq!(ready.phase, PortPhase::OutReady);
  assert_eq!(ready.decode_event(), PortEvent::NoEvent);

  let push = ready.push_out().unwrap();
  assert!(push.enqueue);
  assert!(!push.closed_port);
  assert_eq!(push.state.phase, PortPhase::Pushing);
  assert_eq!(push.state.decode_event(), PortEvent::Push);
  let delivered = push.state.deliver_push().unwrap();
  assert!(!delivered.enqueue);
  assert!(!delivered.closed_port);
  assert_eq!(delivered.state, open);
  assert_eq!(delivered.state.pull_in().unwrap().state.decode_event(), PortEvent::Pull);
}

#[test]
fn a_second_pull_or_push_and_a_push_without_demand_return_protocol_errors() {
  let open = PortState::new();
  assert_eq!(open.push_out(), Err(PortProtocolError::CannotPushWithoutPull));

  let pulling = open.pull_in().unwrap().state;
  assert_eq!(pulling.pull_in(), Err(PortProtocolError::CannotPullTwice));
  assert_eq!(pulling.push_out(), Err(PortProtocolError::CannotPushWithoutPull));
  let ready = pulling.deliver_pull().unwrap();
  assert_eq!(ready.pull_in(), Err(PortProtocolError::CannotPullTwice));
  let pushing = ready.push_out().unwrap().state;
  assert_eq!(pushing.push_out(), Err(PortProtocolError::CannotPushWithoutPull));
}

#[test]
fn operations_on_their_closed_side_return_closed_port_errors() {
  let inlet_closed = PortState::new().cancel_in().state;
  let outlet_closed = PortState::new().complete_out().state;

  assert_eq!(inlet_closed.pull_in(), Err(PortProtocolError::CannotPullClosedPort));
  assert_eq!(outlet_closed.push_out(), Err(PortProtocolError::CannotPushClosedPort));
}

#[test]
fn idle_connection_has_no_event_to_deliver() {
  let open = PortState::new();

  assert_eq!(open.deliver_pull(), None);
  assert_eq!(open.deliver_push(), None);
  assert_eq!(open.deliver_cancel(), None);
  assert_eq!(open.deliver_complete_or_fail(), None);
}

#[test]
fn pull_after_upstream_completion_does_not_enqueue_or_deliver_demand() {
  let completed = PortState::new().complete_out().state;
  let pull = completed.pull_in().unwrap();

  assert!(!pull.enqueue);
  assert!(!pull.closed_port);
  assert_eq!(pull.state.decode_event(), PortEvent::Complete);
  assert_eq!(pull.state.deliver_pull(), None);
}

#[test]
fn completion_and_failure_on_idle_ports_enqueue_then_close_the_inlet_on_delivery() {
  for idle in [PortState::new(), outlet_with_demand()] {
    for (finished, event) in [(idle.complete_out(), PortEvent::Complete), (idle.fail_out(), PortEvent::Fail)] {
      assert!(finished.enqueue, "{event:?}");
      assert!(finished.closed_port, "{event:?}");
      assert_eq!(finished.state.decode_event(), event);

      let delivered = finished.state.deliver_complete_or_fail().unwrap();
      assert!(delivered.closed_port);
      assert!(!delivered.enqueue);
      assert_eq!(delivered.state.decode_event(), PortEvent::NoEvent);
    }
  }
}

#[test]
fn a_queued_push_is_delivered_before_completion_or_failure() {
  let pushing = outlet_with_demand().push_out().unwrap().state;
  for (finished, event) in [(pushing.complete_out(), PortEvent::Complete), (pushing.fail_out(), PortEvent::Fail)] {
    assert!(!finished.enqueue, "{event:?}");
    assert!(finished.closed_port);
    assert_eq!(finished.state.decode_event(), PortEvent::PushThenClose);
    assert_eq!(finished.state.deliver_complete_or_fail(), None);

    let pushed = finished.state.deliver_push().unwrap();
    assert!(pushed.enqueue);
    assert!(!pushed.closed_port);
    assert_eq!(pushed.state.decode_event(), event);
    let closed = pushed.state.deliver_complete_or_fail().unwrap();
    assert!(closed.closed_port);
    assert_eq!(closed.state.decode_event(), PortEvent::NoEvent);
  }
}

#[test]
fn closing_while_a_pull_is_queued_reuses_the_queued_event_for_the_terminal_signal() {
  let pulling = PortState::new().pull_in().unwrap().state;

  for (finished, event) in [
    (pulling.complete_out(), PortEvent::Complete),
    (pulling.fail_out(), PortEvent::Fail),
    (pulling.cancel_in(), PortEvent::Cancel),
  ] {
    assert!(!finished.enqueue, "{event:?}");
    assert!(finished.closed_port);
    assert_eq!(finished.state.decode_event(), event);
    assert_eq!(finished.state.deliver_pull(), None);
  }
}

#[test]
fn cancelling_an_idle_connection_enqueues_cancellation_and_delivery_closes_the_outlet() {
  for idle in [PortState::new(), outlet_with_demand()] {
    let cancelled = idle.cancel_in();
    assert!(cancelled.enqueue);
    assert!(cancelled.closed_port);
    assert_eq!(cancelled.state.decode_event(), PortEvent::Cancel);

    let delivered = cancelled.state.deliver_cancel().unwrap();
    assert!(!delivered.enqueue);
    assert!(delivered.closed_port);
    assert_eq!(delivered.state.decode_event(), PortEvent::NoEvent);
  }
}

#[test]
fn cancelling_with_a_queued_push_discards_the_element_without_duplicate_enqueue() {
  let pushing = outlet_with_demand().push_out().unwrap().state;
  let cancelled = pushing.cancel_in();

  assert!(!cancelled.enqueue);
  assert!(cancelled.closed_port);
  assert_eq!(cancelled.state.decode_event(), PortEvent::Cancel);
  assert_eq!(cancelled.state.deliver_push(), None);
}

#[test]
fn pushing_to_a_cancelled_inlet_uses_up_the_demand_and_leaves_the_pending_cancel_for_delivery() {
  let cancelled = outlet_with_demand().cancel_in().state;
  let ignored = cancelled.push_out().unwrap();

  let state = PortState { phase: PortPhase::Pushing, ..cancelled };
  assert_eq!(ignored, PortTransition { state, enqueue: false, closed_port: false });
  assert_eq!(state.push_out(), Err(PortProtocolError::CannotPushWithoutPull));
  assert_eq!(state.decode_event(), PortEvent::Cancel);
  assert_eq!(state.deliver_push(), None);
  assert!(state.deliver_cancel().unwrap().closed_port);
}

#[test]
fn closing_the_remaining_side_does_not_enqueue_when_its_peer_is_already_closed() {
  let inlet_closed = PortState::new().cancel_in().state;
  let outlet_closed = PortState::new().complete_out().state;

  for closed in [inlet_closed.complete_out(), inlet_closed.fail_out(), outlet_closed.cancel_in()] {
    assert!(closed.closed_port);
    assert!(!closed.enqueue);
    assert!(!closed.state.in_failed);
    assert_eq!(closed.state.decode_event(), PortEvent::NoEvent);
  }
}

#[test]
fn a_closed_connection_cannot_close_again_or_deliver_another_event() {
  let state = PortState::new().complete_out().state.deliver_complete_or_fail().unwrap().state;
  let unchanged = PortTransition { state, enqueue: false, closed_port: false };

  assert_eq!(state.complete_out(), unchanged);
  assert_eq!(state.fail_out(), unchanged);
  assert_eq!(state.cancel_in(), unchanged);
  assert_eq!(state.decode_event(), PortEvent::NoEvent);
  assert_eq!(state.deliver_pull(), None);
  assert_eq!(state.deliver_push(), None);
  assert_eq!(state.deliver_cancel(), None);
  assert_eq!(state.deliver_complete_or_fail(), None);
}

#[test]
fn a_cancellation_discards_the_element_only_while_it_still_reaches_the_upstream() {
  let open = outlet_with_demand();
  assert!(open.cancel_discards_element());
  assert!(open.cancel_in().state.cancel_discards_element(), "a second cancellation before delivery");

  for ended in [open.complete_out().state, open.fail_out().state] {
    assert!(!ended.cancel_discards_element());
    assert_eq!(ended.cancel_in().state.decode_event(), PortEvent::NoEvent);
  }
}
