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

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem},
  drop_one_by_one::DropOneByOne,
  message::Message,
  routing::{
    consistent_hashing::{ConsistentHashMapping, ConsistentHashableEnvelope, ConsistentHashingRoutingLogic},
    selection::SelectedRoutee,
    Broadcast, BroadcastRoutingLogic, CustomRoutee, RoundRobinRoutingLogic, Routee, Router, RoutingLogic,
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
  let system = ActorSystem::new("counts", Arc::new(ChannelBoundary::new()));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let routees: Vec<Routee> =
    (0..4).map(|place| Routee::Custom(Arc::new(Noted { place, seen: seen.clone() }))).collect();
  let logic = ConsistentHashingRoutingLogic::new(&system, 10, ConsistentHashMapping::empty());
  let mapped = logic.with_hash_mapping(ConsistentHashMapping::new(|message: &Message| {
    message.downcast_ref::<ConsistentHashableEnvelope>().map(|envelope| envelope.hash_key().clone())
  }));
  for key in 0..20 {
    let message = Message::new(ConsistentHashableEnvelope::new(1_u32, format!("key-{key}")));
    let first = logic.select(&message, &routees);
    let mut again = SelectedRoutee::None;
    let bytes = allocated_bytes(|| again = logic.select(&message, &routees));
    assert_eq!(bytes, 0);
    assert_eq!(again, first);
    assert_eq!(first, mapped.select(&message, &routees), "a key that is lent has the hash of its copy");
  }
}

#[test]
fn broadcast_and_round_robin_select_without_allocating() {
  let routees = [Routee::Several(DropOneByOne(vec![Routee::NoRoutee])), Routee::NoRoutee];
  let message = Message::new(7_u32);
  let broadcast = BroadcastRoutingLogic::new();
  let round_robin = RoundRobinRoutingLogic::new();
  let mut all = SelectedRoutee::None;
  let mut first = SelectedRoutee::None;
  let broadcast_bytes = allocated_bytes(|| all = broadcast.select(&message, &routees));
  let round_robin_bytes = allocated_bytes(|| first = round_robin.select(&message, &routees));
  assert_eq!((broadcast_bytes, round_robin_bytes), (0, 0));
  assert_eq!(all, SelectedRoutee::Several(&routees));
  assert_eq!(first, SelectedRoutee::One(&routees[0]));
}

#[test]
fn selections_preserve_delivery_and_dead_letters_when_taken_into_ownership() {
  counted("selection", |rig| {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let noted = |place| Routee::Custom(Arc::new(Noted { place, seen: seen.clone() }));
    let routees = [noted(0), noted(1), Routee::NoRoutee, noted(0)];
    let sender = rig.system.dead_letters();
    let message = Message::new(7_u32);
    let broadcast = BroadcastRoutingLogic::new();
    for (target, absent, expected) in [
      (broadcast.select(&message, &[]), true, vec![]),
      (SelectedRoutee::One(&routees[2]), true, vec![]),
      (SelectedRoutee::Owned(Routee::NoRoutee), true, vec![]),
      (SelectedRoutee::Several(&[]), false, vec![]),
      (SelectedRoutee::One(&routees[1]), false, vec![(1, 7)]),
      (SelectedRoutee::Owned(noted(0)), false, vec![(0, 7)]),
      (broadcast.select(&message, &routees), false, vec![(0, 7), (1, 7), (0, 7)]),
    ] {
      assert_eq!(target.is_no_routee(), absent);
      target.send(message.clone(), sender.clone());
      assert_eq!(*seen.lock().unwrap(), expected);
      seen.lock().unwrap().clear();
      let owned = target.into_routee();
      assert_eq!(owned == Routee::NoRoutee, absent);
      owned.send(message.clone(), sender.clone());
      assert_eq!(*seen.lock().unwrap(), expected);
      seen.lock().unwrap().clear();
    }
    Counts::default()
  });
}

/// Always selects the group, including when the router has no routees.
struct SelectGroup;

impl RoutingLogic for SelectGroup {
  fn select<'a>(&self, _message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    SelectedRoutee::Several(routees)
  }
}

#[test]
fn only_an_absent_destination_reaches_the_dead_letter_sink() {
  counted("selection-fallback", |rig| {
    let forwarded = Arc::new(Mutex::new(Vec::new()));
    let sink = rig.system.function_ref("forwarded", {
      let forwarded = forwarded.clone();
      move |_, message| forwarded.lock().unwrap().push(*message.downcast_ref::<u32>().unwrap())
    });
    let sender = rig.system.dead_letters();
    let group = Router::new(Arc::new(SelectGroup), vec![]);
    let absent = Router::new(Arc::new(BroadcastRoutingLogic::new()), vec![]);
    let payload = Message::new(1_u32);
    let bytes = allocated_bytes(|| group.route(payload, sender.clone(), &sink));
    absent.route(Message::new(2_u32), sender, &sink);
    rig.run_all();
    assert_eq!(*forwarded.lock().unwrap(), [2]);
    assert_eq!(bytes, 0);
    Counts::default()
  });
}
