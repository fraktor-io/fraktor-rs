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

use crate::port::transitions::PortChaseTransition;
use crate::port::{PortChaseState, PortEvent, PortPhase, PortProtocolError, PortState};

fn outlet_with_demand() -> PortChaseState {
  let pulled = PortChaseState::new().pull_in_chased().unwrap();
  PortChaseState { port: pulled.state.port.deliver_pull().unwrap(), ..PortChaseState::new() }
}

#[test]
fn a_chased_pull_uses_the_pull_slot_without_enqueuing() {
  let transition = PortChaseState::default().pull_in_chased().unwrap();

  assert!(!transition.enqueue);
  assert!(!transition.closed_port);
  assert!(transition.state.chased_pull);
  assert!(!transition.state.chased_push);
  assert_eq!(transition.state.port.decode_event(), PortEvent::Pull);
}

#[test]
fn a_chased_push_uses_the_push_slot_without_enqueuing() {
  let transition = outlet_with_demand().push_out_chased().unwrap();

  assert!(!transition.enqueue);
  assert!(!transition.closed_port);
  assert!(transition.state.chased_push);
  assert!(!transition.state.chased_pull);
  assert_eq!(transition.state.port.decode_event(), PortEvent::Push);
}

#[test]
fn chasing_propagates_protocol_errors() {
  let open = PortChaseState::new();
  assert_eq!(open.push_out_chased(), Err(PortProtocolError::CannotPushWithoutPull));

  let pulling = open.pull_in_chased().unwrap().state;
  assert_eq!(pulling.pull_in_chased(), Err(PortProtocolError::CannotPullTwice));
}

#[test]
fn chasing_does_not_allocate_a_slot_for_a_pull_or_push_to_a_closed_peer() {
  let completed = PortChaseState::new().complete_out_with_chase().state;
  let pull = completed.pull_in_chased().unwrap();
  assert!(!pull.enqueue);
  assert!(!pull.state.chased_pull);
  assert_eq!(pull.state.port.decode_event(), PortEvent::Complete);

  let cancelled = outlet_with_demand().cancel_in_with_chase().state;
  let port = PortState { phase: PortPhase::Pushing, ..cancelled.port };
  assert_eq!(
    cancelled.push_out_chased(),
    Ok(PortChaseTransition { state: PortChaseState { port, ..cancelled }, enqueue: false, closed_port: false })
  );
}

#[test]
fn completion_and_failure_move_a_chased_push_to_the_queue_for_ordered_delivery() {
  let pushing = outlet_with_demand().push_out_chased().unwrap().state;
  for (closing, event) in
    [(pushing.complete_out_with_chase(), PortEvent::Complete), (pushing.fail_out_with_chase(), PortEvent::Fail)]
  {
    assert!(closing.enqueue, "{event:?}");
    assert!(closing.closed_port);
    assert!(!closing.state.chased_push);
    assert_eq!(closing.state.port.decode_event(), PortEvent::PushThenClose);

    let pushed = closing.state.port.deliver_push().unwrap();
    assert!(pushed.enqueue);
    assert_eq!(pushed.state.decode_event(), event);
  }
}

#[test]
fn cancellation_moves_a_chased_pull_to_the_queue() {
  let pulling = PortChaseState::new().pull_in_chased().unwrap().state;
  let cancelled = pulling.cancel_in_with_chase();

  assert!(cancelled.enqueue);
  assert!(cancelled.closed_port);
  assert!(!cancelled.state.chased_pull);
  assert_eq!(cancelled.state.port.decode_event(), PortEvent::Cancel);
}

#[test]
fn cancelling_a_chased_pull_after_upstream_completion_clears_the_slot_without_enqueuing() {
  let pulling = PortChaseState::new().pull_in_chased().unwrap().state;
  let completed = pulling.complete_out_with_chase();
  assert!(!completed.enqueue);
  assert!(completed.state.chased_pull);

  let cancelled = completed.state.cancel_in_with_chase();
  assert!(!cancelled.enqueue);
  assert!(cancelled.closed_port);
  assert!(!cancelled.state.chased_pull);
  assert_eq!(cancelled.state.port.decode_event(), PortEvent::NoEvent);
}

#[test]
fn failure_clears_a_chased_push_without_enqueuing_after_downstream_cancellation() {
  let pushing = outlet_with_demand().push_out_chased().unwrap().state;
  let cancelled = pushing.cancel_in_with_chase();
  assert!(!cancelled.enqueue);
  assert!(cancelled.state.chased_push);

  let failed = cancelled.state.fail_out_with_chase();
  assert!(!failed.enqueue);
  assert!(failed.closed_port);
  assert!(!failed.state.chased_push);
  assert_eq!(failed.state.port.decode_event(), PortEvent::NoEvent);
}
