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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/LateConnectSpec.scala`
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
    timeout: Duration::from_secs(3),
    retry_interval: Duration::from_secs(1),
    inject_interval: Duration::from_secs(1),
    liveness_probe_interval: None,
  }
}

#[test]
fn be_established_after_initial_lazy_restart() {
  let clock = FakeClock::new(0);
  let addr_a = UniqueAddress::new(Address::with_host_port("pekko", "systemA", "localhost", 2551), 101);
  let addr_b = UniqueAddress::new(Address::with_host_port("pekko", "systemB", "localhost", 2552), 202);

  let mut system_a: AssociationRegistry<&'static str> = AssociationRegistry::new(addr_a.clone(), settings());

  // System A attempts to send "ping1" before system B is started.
  let first = system_a.send(addr_b.address().clone(), "ping1", clock.now_nanos());
  assert!(first.delivered().is_empty());

  // Advance past handshake-timeout + 1s (4s > 3s) so outbound stream enters lazy restart state.
  clock.advance(Duration::from_secs(4));
  let tick = system_a.on_tick(clock.now_nanos());
  assert_eq!(tick.timed_out(), slice::from_ref(addr_b.address()));
  assert_eq!(tick.dead_letters(), &[(addr_b.address().clone(), "ping1")]);
  assert_eq!(system_a.association(first.association_id()).map(|a| a.phase()), Some(HandshakePhase::TimedOut));

  // System B starts and initiates communication to system A with "ping2".
  let mut system_b: AssociationRegistry<&'static str> = AssociationRegistry::new(addr_b.clone(), settings());
  let b_send = system_b.send(addr_a.address().clone(), "ping2", clock.now_nanos());
  let req_from_b = b_send.handshake_req().expect("system B must emit HandshakeReq").clone();

  // System A accepts inbound HandshakeReq even while its outbound lane is TimedOut.
  let rsp_from_a = match system_a.receive_handshake_req(&req_from_b, clock.now_nanos()) {
    | HandshakeInboundOutcome::AcceptedRequest { reply, .. } => reply,
    | other => panic!("expected AcceptedRequest on system A, got {other:?}"),
  };
  let b_flushed = match system_b.receive_handshake_rsp(&rsp_from_a, clock.now_nanos()) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse on system B, got {other:?}"),
  };
  assert_eq!(b_flushed, vec!["ping2"]);

  // System A admits "ping2" from system B.
  assert_eq!(system_a.evaluate_inbound(first.association_id(), addr_b.uid()), InboundDeliveryDecision::Deliver);

  // System A now sends "ping3" to system B: lazy restart sees B's UID is already known,
  // completes immediately, emits HandshakeReq + delivers "ping3".
  let a_send = system_a.send(addr_b.address().clone(), "ping3", clock.now_nanos());
  assert!(a_send.handshake_req().is_some());
  assert_eq!(a_send.delivered(), &["ping3"]);
  assert_eq!(system_a.association(first.association_id()).map(|a| a.phase()), Some(HandshakePhase::Completed));

  let b_assoc_for_a = system_b.association_by_address(addr_a.address()).expect("B knows A").id();
  assert_eq!(system_b.evaluate_inbound(b_assoc_for_a, addr_a.uid()), InboundDeliveryDecision::Deliver);
}
