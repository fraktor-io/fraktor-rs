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

use super::{
  DemandGate, ElementArrival, EndArrival, Establishment, SubscriberArrival, SubscriptionArrival,
  VirtualProcessorPhase::{
    self, Both, EndWaits, Establishing, EstablishingEnded, Inert, SubscriberWaits, SubscriptionWaits, Vacant,
  },
};

const PHASES: [VirtualProcessorPhase; 8] =
  [Vacant, SubscriberWaits, SubscriptionWaits, EndWaits, Establishing, EstablishingEnded, Both, Inert];

#[test]
fn a_subscriber_stays_only_as_the_first_one() {
  use SubscriberArrival::{End, Establish, Keep, Reject};
  let expected = [
    (SubscriberWaits, Keep),
    (SubscriberWaits, Reject),
    (Establishing, Establish),
    (Inert, End),
    (Establishing, Reject),
    (EstablishingEnded, Reject),
    (Both, Reject),
    (Inert, Reject),
  ];
  assert_eq!(PHASES.map(VirtualProcessorPhase::subscribe), expected);
}

#[test]
fn a_subscription_stays_only_as_the_first_signal_of_a_publisher() {
  use SubscriptionArrival::{Cancel, Establish, Keep};
  let expected = [
    (SubscriptionWaits, Keep),
    (Establishing, Establish),
    (SubscriptionWaits, Cancel),
    (EndWaits, Cancel),
    (Establishing, Cancel),
    (EstablishingEnded, Cancel),
    (Both, Cancel),
    (Inert, Cancel),
  ];
  assert_eq!(PHASES.map(VirtualProcessorPhase::on_subscribe), expected);
}

#[test]
fn an_end_waits_for_a_subscriber_that_can_take_it() {
  use EndArrival::{Forward, ForwardUnsubscribed, Ignore, Keep};
  let expected = [
    (EndWaits, Keep),
    (Inert, ForwardUnsubscribed),
    (EndWaits, Keep),
    (EndWaits, Ignore),
    (EstablishingEnded, Keep),
    (EstablishingEnded, Ignore),
    (Inert, Forward),
    (Inert, Ignore),
  ];
  assert_eq!(PHASES.map(VirtualProcessorPhase::on_end), expected);
}

#[test]
fn an_element_needs_a_subscriber_with_a_subscription() {
  use ElementArrival::{Forward, Ignore, RefuseAndKeep, RefuseAndTell};
  let expected = [
    (EndWaits, RefuseAndKeep),
    (Inert, RefuseAndTell),
    (EndWaits, RefuseAndKeep),
    (EndWaits, Ignore),
    (Establishing, Forward),
    (EstablishingEnded, Forward),
    (Both, Forward),
    (Inert, Ignore),
  ];
  assert_eq!(PHASES.map(VirtualProcessorPhase::on_next), expected);
}

#[test]
fn an_established_subscriber_goes_on_unless_something_happened_in_the_meantime() {
  assert_eq!(Establishing.established(), (Both, Establishment::Open));
  assert_eq!(EstablishingEnded.established(), (EstablishingEnded, Establishment::End));
  for phase in [Vacant, SubscriberWaits, SubscriptionWaits, EndWaits, Both, Inert] {
    assert_eq!(phase.established(), (phase, Establishment::Cancel), "{phase:?}");
  }
}

#[test]
fn only_a_subscriber_with_a_subscription_is_an_actual_one() {
  let expected = [false, false, false, false, true, true, true, false];
  assert_eq!(PHASES.map(VirtualProcessorPhase::has_actual_subscriber), expected);
}

#[test]
fn the_gate_requests_the_sum_when_it_opens() {
  let (gate, now) = DemandGate::default().request(2);
  assert_eq!(now, 0);
  let (gate, now) = gate.request(3);
  assert_eq!(now, 0);
  let (gate, now) = gate.open();
  assert_eq!((gate, now), (DemandGate::PassThrough, 5));
  assert_eq!(gate.request(4), (DemandGate::PassThrough, 4));
  assert_eq!(gate.open(), (DemandGate::PassThrough, 0));
}

#[test]
fn the_gate_requests_nothing_without_a_positive_sum() {
  assert_eq!(DemandGate::new().open(), (DemandGate::PassThrough, 0));
  let (gate, _) = DemandGate::new().request(i64::MAX);
  assert_eq!(gate.open().1, i64::MAX);
  let (gate, _) = gate.request(1);
  assert_eq!(gate.open().1, 0, "the sum wraps around (`StreamLayout.scala:436`)");
}
