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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/HandshakeFailureSpec.scala`
//! (Pekko v2.0.0) onto `AssociationRegistry`, driven in virtual time.

use std::{slice, time::Duration};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  association::{AssociationRegistry, HandshakeInboundOutcome},
  control::UniqueAddress,
  handshake::HandshakeSettings,
};
use fraktor_remote_kernel_domain::{association_state::InboundDeliveryDecision, handshake::HandshakePhase};
use fraktor_remote_testkit::FakeClock;

fn settings() -> HandshakeSettings {
  HandshakeSettings {
    timeout: Duration::from_secs(2),
    retry_interval: Duration::from_secs(1),
    inject_interval: Duration::from_secs(1),
    liveness_probe_interval: None,
  }
}

#[test]
fn allow_for_timeout_and_later_connect() {
  let clock = FakeClock::new(0);
  let addr_a = UniqueAddress::new(Address::with_host_port("pekko", "systemA", "localhost", 2551), 101);
  let addr_b = UniqueAddress::new(Address::with_host_port("pekko", "systemB", "localhost", 2552), 202);

  let mut system_a: AssociationRegistry<&'static str> = AssociationRegistry::new(addr_a.clone(), settings());

  // Send before system B is started; initial HandshakeReq goes unanswered.
  let first = system_a.send(addr_b.address().clone(), "hello", clock.now_nanos());
  assert!(first.delivered().is_empty());
  assert!(first.handshake_req().is_some());

  // Advance longer than handshake-timeout (3s > 2s): handshake times out and drops "hello".
  clock.advance(Duration::from_secs(3));
  let tick = system_a.on_tick(clock.now_nanos());
  assert_eq!(tick.timed_out(), slice::from_ref(addr_b.address()));
  assert_eq!(tick.dead_letters(), &[(addr_b.address().clone(), "hello")]);
  assert_eq!(system_a.association(first.association_id()).map(|a| a.phase()), Some(HandshakePhase::TimedOut));

  // Now system B starts up.
  let mut system_b: AssociationRegistry<&'static str> = AssociationRegistry::new(addr_b.clone(), settings());

  // Sending "hello2" lazily restarts the outbound handshake.
  let second = system_a.send(addr_b.address().clone(), "hello2", clock.now_nanos());
  assert!(second.delivered().is_empty());
  let req = second.handshake_req().expect("lazy restart must emit HandshakeReq").clone();

  let reply = match system_b.receive_handshake_req(&req, clock.now_nanos()) {
    | HandshakeInboundOutcome::AcceptedRequest { reply, .. } => reply,
    | other => panic!("expected AcceptedRequest on system B, got {other:?}"),
  };

  let flushed = match system_a.receive_handshake_rsp(&reply, clock.now_nanos()) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse on system A, got {other:?}"),
  };
  assert_eq!(flushed, vec!["hello2"]);
  let b_assoc_for_a = system_b.association_by_address(addr_a.address()).expect("B knows A").id();
  assert_eq!(system_b.evaluate_inbound(b_assoc_for_a, addr_a.uid()), InboundDeliveryDecision::Deliver);

  // Subsequent messages on the established association are delivered immediately.
  let ping = system_a.send(addr_b.address().clone(), "ping", clock.now_nanos());
  assert!(ping.handshake_req().is_none());
  assert_eq!(ping.delivered(), &["ping"]);
  assert_eq!(system_b.evaluate_inbound(b_assoc_for_a, addr_a.uid()), InboundDeliveryDecision::Deliver);
}
