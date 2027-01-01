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

use alloc::vec::Vec;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::event::EventClass;
use crate::kernel::event::EventStreamBus;
use crate::kernel::event::Subscriber;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::tests::ChannelBoundary;

impl EventStreamBus {
  /// Returns the subscribers an event of `class` reaches, in order.
  pub(crate) fn recipients(&self, class: EventClass) -> Vec<ActorRef> {
    let recipients = self.state.with(|state| state.recipients_of(class));
    recipients.iter().map(|recipient| recipient.actor().clone()).collect()
  }
}

/// A subscriber at `path`, and the count of the messages it has taken.
fn subscriber(path: &str) -> (ActorRef, Arc<AtomicUsize>) {
  let path = ActorPath::from_string(path).expect("the subscriber path parses");
  let taken = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&taken);
  let function = FunctionBoundary::taking_envelopes(move |_| {
    counted.fetch_add(1, Ordering::SeqCst);
  });
  (ActorRef::new(0, 0, path, Arc::new(function)), taken)
}

// The forwarder must keep reaching its subscribers only while the subscription
// table is alive. A dropped table is the state the forwarder hits when the
// stream is gone, and the weak handle must turn that into a silent no-op
// instead of a panic or a delivery. Both halves are observed on the same
// weak handle so a handle that never delivers cannot pass the pair.
#[test]
fn a_weak_handle_delivers_while_the_table_is_alive_and_stays_silent_after_it_is_dropped() {
  let bus = EventStreamBus::new();
  let weak = bus.downgrade();
  let (target, taken) = subscriber("pekko://weak-handle/sys/user/probe");
  bus.subscribe(Some(target), EventClass::any());

  weak.publish(42_u32);
  assert_eq!(taken.load(Ordering::SeqCst), 1, "the weak handle delivers exactly one envelope while the table is alive");

  drop(bus);

  let delivered_before = taken.load(Ordering::SeqCst);
  weak.publish(43_u32);
  assert_eq!(
    taken.load(Ordering::SeqCst),
    delivered_before,
    "a delivery through the weak handle is dropped once the table is gone"
  );
}

#[test]
fn an_upgraded_handle_keeps_the_table_alive_only_until_it_is_dropped() {
  let bus = EventStreamBus::new();
  let weak = bus.downgrade();
  let (target, taken) = subscriber("pekko://upgraded-handle/sys/user/probe");
  bus.subscribe(Some(target), EventClass::any());
  let upgraded = weak.upgrade().expect("the table is alive");

  drop(bus);
  upgraded.publish(42_u32);
  assert_eq!(taken.load(Ordering::SeqCst), 1, "the promoted handle publishes through the original subscription table");

  drop(upgraded);
  assert!(weak.upgrade().is_none(), "no strong owner remains after the promoted handle is dropped");
}

struct Parent;
struct OtherParent;
struct Child;
struct Grandchild;

/// The same actor twice: told the events as they are, and handed them in a form of its own.
struct TwoWays {
  actor: ActorRef,
  told: Subscriber,
  handed: Subscriber,
  by_tell: Arc<AtomicUsize>,
  by_hand: Arc<AtomicUsize>,
  _system: ActorSystem,
}

impl TwoWays {
  fn new() -> Self {
    let system = ActorSystem::new("two-ways", Arc::new(ChannelBoundary::new()));
    let (actor, by_tell) = subscriber("pekko://two-ways/user/probe");
    let by_hand = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&by_hand);
    let handed = Subscriber::handed(actor.clone(), system.downgrade(), move |_| {
      counted.fetch_add(1, Ordering::SeqCst);
      None
    });
    Self { told: Subscriber::told(actor.clone()), actor, handed, by_tell, by_hand, _system: system }
  }

  /// How often the actor was told and handed an event since the last call.
  fn taken(&self) -> (usize, usize) {
    (self.by_tell.swap(0, Ordering::SeqCst), self.by_hand.swap(0, Ordering::SeqCst))
  }
}

// A channel of Pekko holds the actor alone (`event/EventBus.scala:156-160`), so the second
// subscription changes nothing, and the actor gets one event in the form that it can read.
#[test]
fn an_actor_is_handed_an_event_once_whichever_subscription_came_first() {
  for handed_first in [false, true] {
    let bus = EventStreamBus::new();
    let actor = TwoWays::new();
    let (first, second) = if handed_first { (&actor.handed, &actor.told) } else { (&actor.told, &actor.handed) };
    let class = EventClass::of::<Child>();

    assert!(bus.add(first, class));
    assert!(!bus.add(second, class), "the channel has the actor already");
    assert!(!bus.add(second, class));
    assert_eq!(bus.subscribers().len(), 1);
    bus.publish(Child);
    assert_eq!(actor.taken(), (0, 1), "handed first: {handed_first}");

    assert!(bus.unsubscribe(&actor.actor, class));
    assert!(!bus.has_subscriptions(&actor.actor));
    bus.publish(Child);
    assert_eq!(actor.taken(), (0, 0));
  }
}

#[test]
fn both_entries_of_an_actor_follow_the_links_of_their_own_classes() {
  let bus = EventStreamBus::new();
  let actor = TwoWays::new();
  let [parent, other, child, grandchild] = [
    EventClass::of::<Parent>(),
    EventClass::of::<OtherParent>(),
    EventClass::of::<Child>(),
    EventClass::of::<Grandchild>(),
  ];
  bus.declare_subclass(grandchild, child);
  bus.declare_subclass(child, other);
  assert!(bus.add(&actor.told, other));
  bus.publish(Grandchild);
  assert_eq!(actor.taken(), (1, 0));

  // A link that comes later brings the handing over down to the channels that have the actor.
  assert!(bus.add(&actor.handed, parent));
  bus.declare_subclass(child, parent);
  bus.publish(Child);
  bus.publish(Grandchild);
  assert_eq!(actor.taken(), (0, 2));
  bus.publish(OtherParent);
  assert_eq!(actor.taken(), (1, 0), "nothing hands over the events of the other class");

  // What is left below is the subscription to the other class.
  assert!(bus.unsubscribe(&actor.actor, parent));
  bus.publish(Child);
  bus.publish(Grandchild);
  assert_eq!(actor.taken(), (2, 0));

  bus.unsubscribe_all(&actor.actor);
  bus.publish(Grandchild);
  bus.publish(OtherParent);
  assert_eq!(actor.taken(), (0, 0));
  assert!(!bus.has_subscriptions(&actor.actor));
}
