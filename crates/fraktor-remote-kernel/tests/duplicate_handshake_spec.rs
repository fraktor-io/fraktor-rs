// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/DuplicateHandshakeSpec.scala`
//! (Pekko v2.0.0) onto `DuplicateHandshakeStage` and `AssociationRegistry`.

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  association::{AssociationRegistry, DuplicateHandshakeStage, RoutedHandshakeItem},
  control::{HandshakeReq, UniqueAddress},
  handshake::HandshakeTransportSettings,
};
use fraktor_remote_kernel_domain::framing::StreamId;

fn address_a() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1)
}

fn address_b() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2)
}

fn setup() -> (AssociationRegistry<&'static str>, u32, DuplicateHandshakeStage, HandshakeReq) {
  let settings = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);
  let mut registry = AssociationRegistry::new(address_b(), settings);
  let assoc_id = registry.ensure_association(address_a().address().clone(), 0);
  let stage = DuplicateHandshakeStage::new(3);
  let req = HandshakeReq::new(address_a(), address_b().address().clone());
  (registry, assoc_id, stage, req)
}

#[test]
fn duplicate_initial_handshake_req() {
  let (registry, assoc_id, stage, req) = setup();

  let first = stage.route(&registry, assoc_id, 0, RoutedHandshakeItem::HandshakeReq(req.clone()));
  assert_eq!(
    first,
    vec![
      (RoutedHandshakeItem::HandshakeReq(req.clone()), 0),
      (RoutedHandshakeItem::HandshakeReq(req.clone()), 1),
      (RoutedHandshakeItem::HandshakeReq(req.clone()), 2),
    ]
  );

  let msg1 = stage.route(&registry, assoc_id, 0, RoutedHandshakeItem::User("msg1"));
  assert_eq!(msg1, vec![(RoutedHandshakeItem::User("msg1"), 0)]);

  let second = stage.route(&registry, assoc_id, 0, RoutedHandshakeItem::HandshakeReq(req.clone()));
  assert_eq!(
    second,
    vec![
      (RoutedHandshakeItem::HandshakeReq(req.clone()), 0),
      (RoutedHandshakeItem::HandshakeReq(req.clone()), 1),
      (RoutedHandshakeItem::HandshakeReq(req), 2),
    ]
  );
}

#[test]
fn not_duplicate_after_handshake_completed() {
  let (mut registry, assoc_id, stage, req) = setup();

  let initial = stage.route(&registry, assoc_id, 0, RoutedHandshakeItem::HandshakeReq(req.clone()));
  assert_eq!(
    initial,
    vec![
      (RoutedHandshakeItem::HandshakeReq(req.clone()), 0),
      (RoutedHandshakeItem::HandshakeReq(req.clone()), 1),
      (RoutedHandshakeItem::HandshakeReq(req.clone()), 2),
    ]
  );

  let msg1 = stage.route(&registry, assoc_id, 0, RoutedHandshakeItem::User("msg1"));
  assert_eq!(msg1, vec![(RoutedHandshakeItem::User("msg1"), 0)]);

  let (completion, _) = registry.complete_handshake_by_id(assoc_id, address_a().uid(), 1);
  assert!(completion.registration().permits_completion());

  let msg2 = stage.route(&registry, assoc_id, 0, RoutedHandshakeItem::User("msg2"));
  assert_eq!(msg2, vec![(RoutedHandshakeItem::User("msg2"), 0)]);

  let after = stage.route(&registry, assoc_id, 0, RoutedHandshakeItem::HandshakeReq(req.clone()));
  assert_eq!(after, vec![(RoutedHandshakeItem::HandshakeReq(req), 0)]);

  let msg3 = stage.route(&registry, assoc_id, 0, RoutedHandshakeItem::User("msg3"));
  assert_eq!(msg3, vec![(RoutedHandshakeItem::User("msg3"), 0)]);
}

#[test]
fn missing_association_does_not_claim_uid_ownership() {
  let (mut registry, assoc_id, _, _) = setup();
  let (missing, _) = registry.complete_handshake_by_id(999, 42, 1);
  assert!(missing.transition().is_none());
  assert!(registry.association_by_uid(42).is_none());

  let (real, _) = registry.complete_handshake_by_id(assoc_id, 42, 2);
  assert!(real.registration().permits_completion());
  assert!(real.transition().is_some());
  assert_eq!(registry.association_by_uid(42).map(|a| a.id()), Some(assoc_id));
}

#[test]
fn preserves_arrival_lane_on_passthrough() {
  let (mut registry, assoc_id, stage, req) = setup();
  assert_eq!(
    stage.route(&registry, assoc_id, 2, RoutedHandshakeItem::User("u")),
    vec![(RoutedHandshakeItem::User("u"), 2)]
  );
  let (done, _) = registry.complete_handshake_by_id(assoc_id, address_a().uid(), 1);
  assert!(done.registration().permits_completion());
  assert_eq!(
    stage.route(&registry, assoc_id, 2, RoutedHandshakeItem::HandshakeReq(req.clone())),
    vec![(RoutedHandshakeItem::HandshakeReq(req), 2)]
  );
  assert_eq!(
    stage.route(&registry, assoc_id, 1, RoutedHandshakeItem::User("v")),
    vec![(RoutedHandshakeItem::User("v"), 1)]
  );
}
