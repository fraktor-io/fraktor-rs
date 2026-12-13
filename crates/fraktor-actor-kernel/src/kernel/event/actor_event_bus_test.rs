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

use alloc::vec;
use std::sync::{mpsc, Arc};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::event::EventStream;
use crate::kernel::message::Message;
use crate::kernel::tests::ChannelBoundary;

use super::ActorEventBus;

mod actor_event_bus_order_mbt_test;
mod event_bus_classification_mbt_test;
mod event_bus_classification_pbt_test;
mod event_bus_cleanup_mbt_test;

#[test]
fn dropping_a_bus_releases_its_shared_state_before_the_subscriber_stops() {
  let mut system = ActorSystem::new("DroppedBusTable", Arc::new(ChannelBoundary::new()));
  let subscriber = system.function_ref("subscriber", |_, _| {});
  let classifier = system.dead_letters();
  let mut bus = ActorEventBus::new(system.downgrade(), system.event_stream(), "DroppedBusTable.Bus", true, {
    let classifier = classifier.clone();
    move |_: &u32| classifier.clone()
  });
  assert!(bus.subscribe(subscriber.clone(), classifier));
  let shared = Arc::downgrade(&bus.shared);
  assert!(shared.upgrade().is_some());
  assert!(!system.is_actor_terminated(&subscriber));

  drop(bus);

  assert!(
    shared.upgrade().is_none(),
    "the termination callback must not retain the shared subscription state after the bus is dropped"
  );
  assert!(!system.is_actor_terminated(&subscriber));
  system.terminate();
}

#[test]
fn an_expired_stream_leaves_the_shared_state_unchanged_on_termination() {
  let mut system = ActorSystem::new("ExpiredBusStream", Arc::new(ChannelBoundary::new()));
  // The system retains its default stream, so use an independently owned stream.
  let stream = EventStream::new(system.downgrade(), false);
  let stream_weak = stream.downgrade();
  let subscriber = system.function_ref("subscriber", |_, _| {});
  let classifier = system.dead_letters();
  let mut bus = ActorEventBus::new(system.downgrade(), stream, "ExpiredBusStream.Bus", true, {
    let classifier = classifier.clone();
    move |_: &u32| classifier.clone()
  });
  assert!(bus.subscribe(subscriber.clone(), classifier.clone()));
  // Retain only the shared state to exercise stream expiration independently
  // of its expiration. The subscription table itself is owned by the bus
  // without a lock (stage 1 of #234), so it cannot be retained on its own;
  // the table's contents are checked here, before the bus is dropped.
  let shared = Arc::clone(&bus.shared);
  assert_eq!(bus.subscriptions.subscribers_of(&classifier), vec![subscriber.clone()]);
  assert!(shared.with(|shared| shared.watched.contains(&subscriber)));
  assert!(stream_weak.upgrade().is_some());

  drop(bus);
  assert!(stream_weak.upgrade().is_none(), "the callback must not retain the independent stream");
  system.stop(&subscriber);

  assert!(system.is_actor_terminated(&subscriber));
  assert!(
    shared.with(|shared| shared.watched.contains(&subscriber)),
    "stream upgrade failure must leave the registration unchanged"
  );
  assert!(
    shared.with(|shared| shared.pending_removals.is_empty()),
    "stream upgrade failure must not record a pending removal"
  );
  system.terminate();
}

/// Pekko's `ManagedActorClassification.publish` sends `_ ! event` from the
/// bus, which is no actor, so the subscribers get `Actor.noSender`
/// (EventBus.scala:395-398), which a function reference receives as `None`
/// (#1810).
#[test]
fn publish_reaches_a_subscriber_with_no_sender() {
  let mut system = ActorSystem::new("ActorBusPublishSender", Arc::new(ChannelBoundary::new()));
  let (senders_to, senders) = mpsc::channel();
  let subscriber = system.function_ref("subscriber", move |sender: Option<&ActorRef>, message: Message| {
    if message.downcast_ref::<u32>().is_some() {
      senders_to.send(sender.cloned()).ok();
    }
  });
  let classifier = system.dead_letters();
  let mut bus = ActorEventBus::new(system.downgrade(), system.event_stream(), "ActorBusPublishSender.Bus", false, {
    let classifier = classifier.clone();
    move |_: &u32| classifier.clone()
  });
  assert!(bus.subscribe(subscriber, classifier));

  bus.publish(&7_u32);
  system.run_until_idle();

  assert_eq!(senders.try_recv().expect("the subscriber receives the event"), None);
}
