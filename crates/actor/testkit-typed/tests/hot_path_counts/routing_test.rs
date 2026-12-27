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

//! What a router allocates to choose the routees of a message.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  message::Message,
  routing::{
    consistent_hashing::{ConsistentHashMapping, ConsistentHashableEnvelope, ConsistentHashingRoutingLogic},
    Broadcast, CustomRoutee, RoundRobinRoutingLogic, Routee, Router, RoutingLogic,
  },
};

use super::harness::{allocated_bytes, counted, Counts};

/// A routee that notes its place, in memory that the test has reserved.
struct Noted {
  place: usize,
  seen: Arc<Mutex<Vec<(usize, u32)>>>,
}

impl CustomRoutee for Noted {
  fn send(&self, message: Message, _sender: ActorRef) {
    let value = *message.downcast_ref::<u32>().expect("the payload comes without its envelope");
    self.seen.lock().unwrap().push((self.place, value));
  }
}

#[test]
fn a_broadcast_reaches_the_routees_in_order_and_copies_none_of_them() {
  counted("broadcast", |rig| {
    let seen = Arc::new(Mutex::new(Vec::with_capacity(8)));
    // The first use of a lock takes memory on some platforms.
    drop(seen.lock().unwrap());
    let noted = |place| Routee::Custom(Arc::new(Noted { place, seen: seen.clone() }));
    // A routee that is there twice gets the message twice.
    let routees = vec![noted(0), noted(1), noted(2)];
    let twice = routees[1].clone();
    let router = Router::new(Arc::new(RoundRobinRoutingLogic::new()), routees).add_routee(twice);
    let (message, dead_letters) = (Message::new(Broadcast::new(7_u32)), rig.system.dead_letters());

    let bytes = allocated_bytes(|| router.route(message, dead_letters.clone(), &dead_letters));

    assert_eq!(*seen.lock().unwrap(), [(0, 7), (1, 7), (2, 7), (1, 7)]);
    assert_eq!(bytes, 0);
    Counts::default()
  });
}

#[test]
fn an_envelope_lends_its_hash_key() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let routees: Vec<Routee> =
    (0..4).map(|place| Routee::Custom(Arc::new(Noted { place, seen: seen.clone() }))).collect();
  let logic = ConsistentHashingRoutingLogic::new(10, ConsistentHashMapping::empty());
  let mapped = logic.with_hash_mapping(ConsistentHashMapping::new(|message: &Message| {
    message.downcast_ref::<ConsistentHashableEnvelope>().map(|envelope| envelope.hash_key().clone())
  }));
  for key in 0..20 {
    let message = Message::new(ConsistentHashableEnvelope::new(1_u32, format!("key-{key}")));
    let first = logic.select(&message, &routees);
    let mut again = Routee::NoRoutee;
    let bytes = allocated_bytes(|| again = logic.select(&message, &routees));
    assert_eq!(bytes, 0);
    assert_eq!(again, first);
    assert_eq!(first, mapped.select(&message, &routees), "a key that is lent has the hash of its copy");
  }
}
