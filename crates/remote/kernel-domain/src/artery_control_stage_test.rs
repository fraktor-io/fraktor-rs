// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::{
  incarnation_step, next_outbound_slot, route_inbound_control, route_unsequenced, InboundControlAction::*,
  IncarnationStep, OutboundControlPick::*, UnsequencedRoute,
};

#[test]
fn queued_traffic_precedes_a_fresh_offer() {
  assert_eq!(next_outbound_slot(false, false), Wait);
  assert_eq!(next_outbound_slot(false, true), EmitSysMsg);
  for upstream in [true, false] {
    assert_eq!(next_outbound_slot(true, upstream), EmitControl);
  }
}

#[test]
fn a_control_never_reaches_downstream() {
  assert_eq!(route_inbound_control(true, true), NotifyObservers);
  assert_eq!(route_inbound_control(true, false), DropUnobservedControl);
  for observers in [true, false] {
    assert_eq!(route_inbound_control(false, observers), ForwardToNextStage);
  }
}

#[test]
fn expiry_is_strict_and_requires_pending_messages() {
  assert!(!super::delivery_expired(true, 5, 5));
  assert!(super::delivery_expired(true, 6, 5));
  assert!(!super::delivery_expired(false, i64::MAX, 0));
}

#[test]
fn a_handshake_request_overtakes_the_queue_but_never_waits() {
  for resending in [true, false] {
    assert_eq!(route_unsequenced(true, true, resending), UnsequencedRoute::Push);
    assert_eq!(route_unsequenced(true, false, resending), UnsequencedRoute::Discard);
  }
}

#[test]
fn other_unsequenced_messages_keep_their_place() {
  assert_eq!(route_unsequenced(false, true, false), UnsequencedRoute::Push);
  for (available, resending) in [(true, true), (false, true), (false, false)] {
    assert_eq!(route_unsequenced(false, available, resending), UnsequencedRoute::Queue);
  }
}

#[test]
fn only_a_used_numbering_is_cleared_for_another_incarnation() {
  assert_eq!(incarnation_step(true, 1, 2), IncarnationStep::Clear);
  assert_eq!(incarnation_step(true, 2, 1), IncarnationStep::Clear);
  assert_eq!(incarnation_step(true, 2, 2), IncarnationStep::Keep);
  assert_eq!(incarnation_step(false, 1, 2), IncarnationStep::Adopt);
}
