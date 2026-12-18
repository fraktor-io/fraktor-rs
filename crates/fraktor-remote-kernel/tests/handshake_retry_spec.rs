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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/HandshakeRetrySpec.scala`
//! (Pekko v2.0.0) onto `AssociationRegistry`, driven in virtual time.

use std::time::Duration;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  association::{AssociationRegistry, HandshakeInboundOutcome},
  control::UniqueAddress,
  handshake::HandshakeSettings,
};
use fraktor_remote_kernel_domain::association_state::InboundDeliveryDecision;
use fraktor_remote_testkit::FakeClock;

fn settings() -> HandshakeSettings {
  HandshakeSettings {
    timeout: Duration::from_secs(10),
    retry_interval: Duration::from_secs(1),
    inject_interval: Duration::from_secs(1),
    liveness_probe_interval: None,
  }
}

#[test]
fn be_retried_during_handshake_timeout_without_message_loss() {
  let clock = FakeClock::new(0);
  let addr_a = UniqueAddress::new(Address::with_host_port("pekko", "systemA", "localhost", 2551), 101);
  let addr_b = UniqueAddress::new(Address::with_host_port("pekko", "systemB", "localhost", 2552), 202);

  let mut system_a: AssociationRegistry<&'static str> = AssociationRegistry::new(addr_a.clone(), settings());

  // Send "hello" before system B is up; initial HandshakeReq is lost.
  let first = system_a.send(addr_b.address().clone(), "hello", clock.now_nanos());
  assert!(first.delivered().is_empty());
  assert!(first.handshake_req().is_some());

  // System B starts after 1s, well within the 10s handshake-timeout.
  clock.advance(Duration::from_secs(1));
  let mut system_b: AssociationRegistry<&'static str> = AssociationRegistry::new(addr_b.clone(), settings());

  let tick = system_a.on_tick(clock.now_nanos());
  assert!(tick.timed_out().is_empty());
  assert!(tick.dead_letters().is_empty());
  assert_eq!(tick.retry_requests().len(), 1);
  let retry_req = tick.retry_requests()[0].clone();

  let reply = match system_b.receive_handshake_req(&retry_req, clock.now_nanos()) {
    | HandshakeInboundOutcome::AcceptedRequest { reply, .. } => reply,
    | other => panic!("expected AcceptedRequest on system B, got {other:?}"),
  };

  // Completing the handshake flushes the buffered "hello" without message loss.
  let flushed = match system_a.receive_handshake_rsp(&reply, clock.now_nanos()) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse on system A, got {other:?}"),
  };
  assert_eq!(flushed, vec!["hello"]);

  let b_assoc_for_a = system_b.association_by_address(addr_a.address()).expect("B knows A").id();
  assert_eq!(system_b.evaluate_inbound(b_assoc_for_a, addr_a.uid()), InboundDeliveryDecision::Deliver);

  // Subsequent "ping" is delivered immediately.
  let ping = system_a.send(addr_b.address().clone(), "ping", clock.now_nanos());
  assert_eq!(ping.delivered(), &["ping"]);
  assert_eq!(system_b.evaluate_inbound(b_assoc_for_a, addr_a.uid()), InboundDeliveryDecision::Deliver);
}
