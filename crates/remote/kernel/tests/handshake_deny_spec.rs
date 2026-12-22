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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/HandshakeDenySpec.scala`
//! (Pekko v2.0.0) onto `AssociationRegistry`, driven in virtual time.

use std::{slice, time::Duration};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  association::{AssociationRegistry, HandshakeInboundOutcome},
  control::UniqueAddress,
  handshake::HandshakeSettings,
};
use fraktor_remote_kernel_domain::handshake::HandshakePhase;
use fraktor_remote_testkit::FakeClock;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Identify(&'static str);

#[derive(Debug, Clone, PartialEq, Eq)]
struct ActorIdentity(&'static str, Option<&'static str>);

fn settings() -> HandshakeSettings {
  HandshakeSettings {
    timeout: Duration::from_secs(2),
    retry_interval: Duration::from_secs(1),
    inject_interval: Duration::from_secs(1),
    liveness_probe_interval: None,
  }
}

#[test]
fn be_denied_when_originating_address_is_unknown() {
  let clock = FakeClock::new(0);
  let addr_a = UniqueAddress::new(Address::with_host_port("pekko", "systemA", "localhost", 2551), 101);
  let addr_b_canonical = UniqueAddress::new(Address::with_host_port("pekko", "systemB", "localhost", 2552), 202);
  let addr_b_wrong_host = Address::with_host_port("pekko", "systemB", "127.0.0.1", 2552);

  let mut system_a: AssociationRegistry<Identify> = AssociationRegistry::new(addr_a, settings());
  let mut system_b: AssociationRegistry<Identify> = AssociationRegistry::new(addr_b_canonical, settings());

  // System A addresses System B via 127.0.0.1 while System B's canonical host is localhost.
  let dispatch = system_a.send(addr_b_wrong_host.clone(), Identify("hi echo"), clock.now_nanos());
  assert!(dispatch.delivered().is_empty());
  let req = dispatch.handshake_req().expect("initial send must emit HandshakeReq").clone();

  // System B drops the HandshakeReq addressed to an unknown local address and sends no reply.
  let inbound = system_b.receive_handshake_req(&req, clock.now_nanos());
  assert_eq!(inbound, HandshakeInboundOutcome::DeniedUnknownLocalAddress);
  assert!(system_b.association_by_uid(101).is_none());

  // Handshake timeout elapses: Identify in the outbound queue is drained to dead letters,
  // producing ActorIdentity("hi echo", None).
  clock.advance(Duration::from_secs(2));
  let tick = system_a.on_tick(clock.now_nanos());
  assert_eq!(tick.timed_out(), slice::from_ref(&addr_b_wrong_host));
  assert_eq!(tick.dead_letters(), &[(addr_b_wrong_host, Identify("hi echo"))]);
  assert_eq!(system_a.association(dispatch.association_id()).map(|a| a.phase()), Some(HandshakePhase::TimedOut));

  let identity = tick.dead_letters().first().map(|(_, id)| ActorIdentity(id.0, None));
  assert_eq!(identity, Some(ActorIdentity("hi echo", None)));
}
