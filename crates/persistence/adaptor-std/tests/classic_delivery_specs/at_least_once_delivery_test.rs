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

//! `persistence/src/test/scala/org/apache/pekko/persistence/AtLeastOnceDeliverySpec.scala`.
//!
//! The redelivery intervals are dilated as the waits are, so the time factor keeps their ratio.

use std::{
  collections::{BTreeMap, BTreeSet},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef, Props},
  serialization::setup::SerializationSetup,
};
use fraktor_persistence_kernel::{
  classic::{EventsourcedActor, UnconfirmedWarning},
  delivery::DeliveryError,
  snapshot::protocol::SaveSnapshotSuccess,
};
use fraktor_persistence_testkit::{dilated, memory::InMemoryJournal};
use fraktor_testkit::test_kit::{ReceiveWhile, TestProbe};

use crate::{
  delivery_actors::{
    destination_props, unreliable_props, Action, Boom, DeliverToStarSelection, Evt, Req, ReqAck, SaveSnap, Sender, Snap,
  },
  fixture::{expect, DeliverySpec, JsonSerializer, EXPECT},
};

const NAME: &str = "AtLeastOnceDeliverySpec";

fn delivery_spec() -> DeliverySpec {
  let types = SerializationSetup::new(|cx| {
    let event = cx.types().register::<Evt>("example.Evt");
    let snapshot = cx.types().register::<Snap>("example.Snap");
    vec![
      JsonSerializer::<Evt>::details("event", 5_191, event),
      JsonSerializer::<Snap>::details("snapshot", 5_192, snapshot),
    ]
  });
  DeliverySpec::new(NAME, InMemoryJournal::new(), types)
}

/// The system of a case with one destination `A`, its probe and the probe of the sender.
struct Scene {
  spec: DeliverySpec,
  probe: TestProbe,
  probe_a: TestProbe,
  destinations: BTreeMap<char, ActorPath>,
}

impl Scene {
  /// `A` loses every `drop_mod`th message, if there is one.
  fn new(drop_mod: Option<u32>) -> Self {
    let mut spec = delivery_spec();
    let probe = spec.probe();
    let probe_a = spec.probe();
    let mut destination = spec.system.actor_of(destination_props(probe_a.ref_handle()));
    if let Some(drop_mod) = drop_mod {
      destination = spec.system.actor_of(unreliable_props(drop_mod, destination));
    }
    Self { spec, probe, probe_a, destinations: BTreeMap::from([('A', destination.path())]) }
  }

  /// `senderProps(probe.ref, name, redeliver_interval, 5, 1000, destinations, async = false)`.
  fn sender(&self, redeliver_interval: Duration) -> Sender {
    Sender {
      test_actor: self.probe.ref_handle(),
      name: NAME.into(),
      redeliver_interval: dilated(redeliver_interval),
      warn_after_number_of_unconfirmed_attempts: 5,
      redelivery_burst_limit: 1000,
      destinations: self.destinations.clone(),
      is_async: false,
      actor_selection_delivery: false,
    }
  }

  fn start(&mut self, props: Props) -> ActorRef {
    self.spec.system.actor_of_named(props, NAME).expect("the sender")
  }

  fn req(&self, sender: &ActorRef, payload: &str) {
    self.probe.send(sender, Req(payload.into()));
  }

  fn expect_req_ack(&mut self) {
    expect(&mut self.probe, &ReqAck);
  }

  fn expect_action(&mut self, id: u64, payload: &str) {
    expect(&mut self.probe_a, &Action::new(id, payload));
  }

  fn expect_no_action(&mut self, max: Duration) {
    self.probe_a.expect_no_message(dilated(max));
  }

  /// Sends `a-1` to `a-4` through a destination that loses `a-3`, and returns before its redelivery.
  /// `then` runs right after the last request.
  fn lose_the_third_action(&mut self, sender: &ActorRef, then: impl FnOnce(&Self)) {
    self.req(sender, "a-1");
    self.expect_req_ack();
    self.expect_action(1, "a-1");

    self.req(sender, "a-2");
    self.expect_req_ack();
    self.expect_action(2, "a-2");

    self.req(sender, "a-3");
    self.req(sender, "a-4");
    then(self);
    self.expect_req_ack();
    self.expect_req_ack();
    self.expect_action(4, "a-4");
  }
}

/// `deliver messages in order when nothing is lost` (`AtLeastOnceDeliverySpec.scala:211-221`). The
/// original does not hand its parameter to the sender, so both of its cases deliver to the path.
fn deliver_messages_in_order_when_nothing_is_lost() {
  let mut scene = Scene::new(None);
  let props = scene.sender(Duration::from_millis(1000)).props();
  let sender = scene.start(props);
  scene.req(&sender, "a");
  scene.expect_req_ack();
  scene.expect_action(1, "a");
  scene.expect_no_action(Duration::from_secs(1));
  scene.spec.stop();
}

#[test]
fn deliver_messages_in_order_when_nothing_is_lost_using_actor_selection_true() {
  deliver_messages_in_order_when_nothing_is_lost();
}

#[test]
fn deliver_messages_in_order_when_nothing_is_lost_using_actor_selection_false() {
  deliver_messages_in_order_when_nothing_is_lost();
}

/// `re-deliver lost messages` (`AtLeastOnceDeliverySpec.scala:223-256`).
fn re_deliver_lost_messages(actor_selection_delivery: bool) {
  let mut scene = Scene::new(Some(3));
  let props = Sender { actor_selection_delivery, ..scene.sender(Duration::from_secs(2)) }.props();
  let sender = scene.start(props);
  scene.lose_the_third_action(&sender, |_| {});
  scene.expect_action(3, "a-3");
  scene.expect_no_action(Duration::from_secs(1));
  scene.spec.stop();
}

#[test]
fn re_deliver_lost_messages_using_actor_selection_true() {
  re_deliver_lost_messages(true);
}

#[test]
fn re_deliver_lost_messages_using_actor_selection_false() {
  re_deliver_lost_messages(false);
}

/// `not allow using actorSelection with wildcards` (`AtLeastOnceDeliverySpec.scala:259-262`).
#[test]
fn not_allow_using_actor_selection_with_wildcards() {
  let mut spec = delivery_spec();
  let mut test_actor = spec.probe();
  let actor = spec.system.actor_of(EventsourcedActor::props(|| DeliverToStarSelection(NAME.into())));
  test_actor.send(&actor, "anything, really.".to_string());
  let refusal = test_actor.expect_msg_type_within::<DeliveryError>(EXPECT);
  assert!(refusal.to_string().contains("not supported"), "{refusal}");
  spec.stop();
}

/// `re-deliver lost messages after restart` (`AtLeastOnceDeliverySpec.scala:264-296`).
#[test]
fn re_deliver_lost_messages_after_restart() {
  let mut scene = Scene::new(Some(3));
  let props = scene.sender(Duration::from_secs(2)).props();
  let sender = scene.start(props);
  scene.lose_the_third_action(&sender, |_| {});

  scene.probe.send(&sender, Boom);
  scene.expect_action(3, "a-3");

  scene.req(&sender, "a-5");
  scene.expect_req_ack();
  scene.expect_action(5, "a-5");
  scene.expect_no_action(Duration::from_secs(1));
  scene.spec.stop();
}

/// `re-send replayed deliveries with an 'initially in-order' strategy, before delivering fresh messages`
/// (`AtLeastOnceDeliverySpec.scala:298-334`).
#[test]
fn re_send_replayed_deliveries_in_order_before_delivering_fresh_messages() {
  let mut scene = Scene::new(Some(2));
  let props = scene.sender(Duration::from_secs(2)).props();
  let sender = scene.start(props);
  for (id, payload, is_lost) in [(1, "a-1", false), (2, "a-2", true), (3, "a-3", false), (4, "a-4", true)] {
    scene.req(&sender, payload);
    scene.expect_req_ack();
    if !is_lost {
      scene.expect_action(id, payload);
    }
  }

  scene.probe.send(&sender, Boom);
  scene.req(&sender, "a-5");
  scene.expect_req_ack();

  scene.expect_action(2, "a-2");
  // a-4 was sent again and lost, so a-5 comes first, and a-4 with a later tick.
  let both = scene.probe_a.receive_n(2, EXPECT);
  let both: Vec<_> = both.iter().map(|action| action.downcast_ref::<Action>().expect("an action").clone()).collect();
  assert!(both.contains(&Action::new(5, "a-5")) && both.contains(&Action::new(4, "a-4")), "{both:?}");
  scene.expect_no_action(Duration::from_secs(1));
  scene.spec.stop();
}

/// `restore state from snapshot` (`AtLeastOnceDeliverySpec.scala:336-372`).
#[test]
fn restore_state_from_snapshot() {
  let mut scene = Scene::new(Some(3));
  let props = scene.sender(Duration::from_secs(2)).props();
  let sender = scene.start(props);
  scene.lose_the_third_action(&sender, |scene| scene.probe.send(&sender, SaveSnap));
  scene.probe.expect_msg_type_within::<SaveSnapshotSuccess>(EXPECT);

  scene.probe.send(&sender, Boom);
  scene.expect_action(3, "a-3");

  scene.req(&sender, "a-5");
  scene.expect_req_ack();
  scene.expect_action(5, "a-5");
  scene.expect_no_action(Duration::from_secs(1));
  scene.spec.stop();
}

/// `warn about unconfirmed messages` (`AtLeastOnceDeliverySpec.scala:374-394`).
#[test]
fn warn_about_unconfirmed_messages() {
  let mut spec = delivery_spec();
  let (probe, probe_a, probe_b) = (spec.probe(), spec.probe(), spec.probe());
  let (path_a, path_b) = (probe_a.ref_handle().path(), probe_b.ref_handle().path());
  let destinations = BTreeMap::from([('A', path_a.clone()), ('B', path_b.clone())]);
  let mut scene = Scene { spec, probe, probe_a, destinations };
  let props =
    Sender { warn_after_number_of_unconfirmed_attempts: 3, ..scene.sender(Duration::from_millis(1000)) }.props();
  let sender = scene.start(props);
  for payload in ["a-1", "b-1", "b-2"] {
    scene.req(&sender, payload);
  }
  for _ in 0..3 {
    scene.expect_req_ack();
  }
  let warnings = scene.probe.receive_while(ReceiveWhile::new().max(Duration::from_secs(5)), |message| {
    message.downcast_ref::<UnconfirmedWarning>().map(|warning| warning.unconfirmed_deliveries.clone())
  });
  let unconfirmed: Vec<_> = warnings.into_iter().flatten().collect();
  let to: BTreeSet<String> = unconfirmed.iter().map(|delivery| delivery.destination.to_string()).collect();
  assert_eq!(to, BTreeSet::from([path_a.to_string(), path_b.to_string()]));
  let messages: BTreeSet<Action> =
    unconfirmed.iter().map(|delivery| delivery.message.downcast_ref::<Action>().expect("an action").clone()).collect();
  assert_eq!(messages, BTreeSet::from([Action::new(1, "a-1"), Action::new(2, "b-1"), Action::new(3, "b-2")]));
  scene.spec.system.stop(&sender);
  scene.spec.stop();
}

/// `re-deliver many lost messages` (`AtLeastOnceDeliverySpec.scala:396-426`).
#[test]
fn re_deliver_many_lost_messages() {
  const N: usize = 100;
  let mut spec = delivery_spec();
  let probe = spec.probe();
  let mut probes = BTreeMap::new();
  let mut destinations = BTreeMap::new();
  for (name, drop_mod) in [('a', 2), ('b', 5), ('c', 3)] {
    let received = spec.probe();
    let props = destination_props(received.ref_handle());
    let target = spec.system.actor_of_named(props, &format!("destination-{name}")).expect("a destination");
    let props = unreliable_props(drop_mod, target);
    let unreliable = spec.system.actor_of_named(props, &format!("unreliable-{name}")).expect("an unreliable actor");
    destinations.insert(name.to_ascii_uppercase(), unreliable.path());
    probes.insert(name, received);
  }
  let probe_a = spec.probe();
  let mut scene = Scene { spec, probe, probe_a, destinations };
  let props = Sender { is_async: true, ..scene.sender(Duration::from_millis(1000)) }.props();
  let sender = scene.start(props);
  for name in probes.keys() {
    for n in 1..=N {
      scene.req(&sender, &format!("{name}-{n}"));
    }
  }
  for (name, received) in &mut probes {
    let actions = received.receive_n(N, Duration::from_secs(20));
    let payloads: BTreeSet<String> = actions
      .iter()
      .filter_map(|action| action.downcast_ref::<Action>())
      .map(|action| action.payload.clone())
      .collect();
    assert_eq!(payloads, (1..=N).map(|n| format!("{name}-{n}")).collect());
  }
  scene.spec.stop();
}

/// `limit the number of messages redelivered at once` (`AtLeastOnceDeliverySpec.scala:428-456`).
#[test]
fn limit_the_number_of_messages_redelivered_at_once() {
  const N: u64 = 10;
  let mut scene = Scene::new(Some(2));
  let props = Sender { redelivery_burst_limit: 2, is_async: true, ..scene.sender(Duration::from_secs(2)) }.props();
  let sender = scene.start(props);
  for n in 1..=N {
    scene.req(&sender, &format!("a-{n}"));
  }

  for n in (1..=N).step_by(2) {
    scene.expect_action(n, &format!("a-{n}"));
  }
  scene.expect_no_action(Duration::from_millis(100));

  // Each tick sends two of the even messages again, and the first of them goes through.
  let mut to_deliver: BTreeSet<u64> = (2..=N).step_by(2).collect();
  for _ in 0..N / 2 {
    to_deliver.remove(&scene.probe_a.expect_msg_type_within::<Action>(EXPECT).id);
    scene.expect_no_action(Duration::from_millis(100));
  }
  assert_eq!(to_deliver, BTreeSet::new());
  scene.spec.stop();
}
