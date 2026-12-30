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

//! Unit tests for [`SendSlot`](super::SendSlot).

use super::{SendAttempt, SendOffer, SendSlot};

/// `WithUdpSend.scala:47-53`, `UdpConnection.scala:116-122`: the pending datagram is asked for first.
#[test]
fn a_taken_slot_refuses_an_empty_datagram_too() {
  for (slot, is_empty, offer, after) in [
    (SendSlot::Free, false, SendOffer::Take, SendSlot::Held),
    (SendSlot::Free, true, SendOffer::Acknowledge, SendSlot::Free),
    (SendSlot::Held, false, SendOffer::Refuse, SendSlot::Held),
    (SendSlot::Held, true, SendOffer::Refuse, SendSlot::Held),
    (SendSlot::Retried, false, SendOffer::Refuse, SendSlot::Retried),
    (SendSlot::Retried, true, SendOffer::Refuse, SendSlot::Retried),
  ] {
    let mut offered = slot;
    assert_eq!((offered.offer(is_empty), offered), (offer, after), "{slot:?}, empty: {is_empty}");
  }
}

/// `WithUdpSend.scala:95-111`: only the first try is followed by another one.
#[test]
fn a_socket_without_a_peer_tries_twice() {
  let mut slot = SendSlot::Held;
  assert_eq!(slot.attempted(false, true), Some(SendAttempt::TryLater));
  assert_eq!(slot, SendSlot::Retried);
  assert_eq!(slot.attempted(false, true), Some(SendAttempt::Fail));
  assert_eq!(slot, SendSlot::Free);
  for waiting in [SendSlot::Held, SendSlot::Retried] {
    let mut slot = waiting;
    assert_eq!((slot.attempted(true, true), slot), (Some(SendAttempt::Done), SendSlot::Free));
  }
}

/// `UdpConnection.scala:157-165`.
#[test]
fn a_connected_socket_tries_once() {
  for (is_sent, attempt) in [(true, SendAttempt::Done), (false, SendAttempt::Fail)] {
    let mut slot = SendSlot::Held;
    assert_eq!((slot.attempted(is_sent, false), slot), (Some(attempt), SendSlot::Free));
  }
}

#[test]
fn a_free_slot_has_nothing_to_try() {
  for is_sent in [true, false] {
    let mut slot = SendSlot::Free;
    assert_eq!((slot.attempted(is_sent, true), slot), (None, SendSlot::Free));
  }
}

/// `WithUdpSend.scala:65-77`: after a failed lookup, the next datagram has both tries again.
#[test]
fn a_cleared_slot_takes_the_next_datagram() {
  for slot in [SendSlot::Free, SendSlot::Held, SendSlot::Retried] {
    let mut slot = slot;
    slot.clear();
    assert_eq!(slot.offer(false), SendOffer::Take);
    assert_eq!(slot.attempted(false, true), Some(SendAttempt::TryLater));
  }
}
