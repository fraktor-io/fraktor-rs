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

//! A typed actor that is subscribed on the classic stream as well as on the typed one (#3957).
//!
//! Both are one table in Pekko, a set of actors for each class
//! (`actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-172`), and every subscriber is told
//! the event object itself (`EventStream.scala:51-54`). So the actor gets an event once and can read
//! it, whichever subscription came first, and the `Unsubscribe` of the typed stream ends both
//! (`EventStreamAdapter.scala:43-45`).

use fraktor_actor_kernel::kernel::{
  actor::{dead_letter::DeadLetter as ClassicDeadLetter, Dropped as ClassicDropped},
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  adapter::typed::TypedActorRefOps,
  eventstream::{AllDeadLetters, DeadLetter, EventStream, EventStreamCommand},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

#[derive(Debug, PartialEq)]
enum Got {
  DeadLetter(u32),
  Dropped(u32),
  Fence(u32),
}

#[derive(Clone, Debug, PartialEq)]
struct Fence(u32);

impl From<Fence> for Got {
  fn from(fence: Fence) -> Self {
    Self::Fence(fence.0)
  }
}

impl From<DeadLetter> for Got {
  fn from(event: DeadLetter) -> Self {
    Self::DeadLetter(event.with_message::<u32, _>(|number| *number).expect("a number"))
  }
}

impl From<AllDeadLetters> for Got {
  fn from(event: AllDeadLetters) -> Self {
    match event {
      | AllDeadLetters::DeadLetter(event) => event.into(),
      | AllDeadLetters::Dropped(event) => {
        Self::Dropped(event.with_message::<u32, _>(|number| *number).expect("a number"))
      },
      | other => panic!("no other event is published: {other:?}"),
    }
  }
}

struct Scene {
  kit: ActorTestKit,
  probe: TestProbe<Got>,
}

impl Scene {
  fn new(name: &str) -> Self {
    let kit = ActorTestKit::new(name);
    let probe = kit.create_test_probe();
    Self { kit, probe }
  }

  /// Sends `command`, and waits until the typed stream has carried it out.
  fn command(&self, command: EventStreamCommand) {
    let fence = self.kit.create_test_probe::<Fence>();
    let stream = self.kit.system().event_stream();
    stream.tell(command);
    stream.tell(EventStream::subscribe(fence.actor_ref().clone()));
    stream.tell(EventStream::publish(Fence(0)));
    fence.expect_message(Fence(0));
    stream.tell(EventStream::unsubscribe(fence.actor_ref().clone()));
  }

  /// Subscribes the actor itself on the classic stream, and answers whether that changed anything.
  fn subscribe_on_the_classic_stream<E: 'static>(&self) -> bool {
    let actor = self.probe.actor_ref().to_classic();
    self.kit.system().classic().event_stream().subscribe(actor, EventClass::of::<E>())
  }

  fn publish_dead_letter(&self, number: u32) {
    let classic = self.kit.system().classic();
    let nobody = classic.dead_letters();
    classic.event_stream().publish(ClassicDeadLetter::new(number, nobody.clone(), nobody));
  }

  fn publish_dropped(&self, number: u32) {
    let classic = self.kit.system().classic();
    classic.event_stream().publish(ClassicDropped::new(number, "published by the test", None, classic.dead_letters()));
  }

  /// Checks that the actor has nothing left to read, and that it still runs.
  fn expect_nothing_else(&self, number: u32) {
    self.probe.actor_ref().tell(Got::Fence(number));
    self.probe.expect_message(Got::Fence(number));
  }
}

#[test]
fn a_typed_subscription_reads_the_events_of_an_earlier_classic_one() {
  let scene = Scene::new("ClassicBeforeTyped");
  assert!(scene.subscribe_on_the_classic_stream::<ClassicDeadLetter>());
  scene.command(EventStream::subscribe(scene.probe.actor_ref().narrow::<DeadLetter>()));

  scene.publish_dead_letter(1);
  scene.probe.expect_message(Got::DeadLetter(1));
  scene.expect_nothing_else(1);

  scene.command(EventStream::unsubscribe(scene.probe.actor_ref().clone()));
  scene.publish_dead_letter(2);
  scene.expect_nothing_else(2);
}

#[test]
fn a_later_classic_subscription_leaves_the_typed_one_as_it_is() {
  let scene = Scene::new("TypedBeforeClassic");
  scene.command(EventStream::subscribe(scene.probe.actor_ref().narrow::<DeadLetter>()));
  assert!(!scene.subscribe_on_the_classic_stream::<ClassicDeadLetter>(), "the actor has the class already");

  scene.publish_dead_letter(1);
  scene.probe.expect_message(Got::DeadLetter(1));
  scene.expect_nothing_else(1);

  scene.command(EventStream::unsubscribe(scene.probe.actor_ref().clone()));
  scene.publish_dead_letter(2);
  scene.expect_nothing_else(2);
}

#[test]
fn a_typed_subscription_to_a_superclass_reads_the_events_of_an_earlier_classic_one() {
  let scene = Scene::new("ClassicBeforeSuperclass");
  assert!(scene.subscribe_on_the_classic_stream::<ClassicDeadLetter>());
  scene.command(EventStream::subscribe(scene.probe.actor_ref().narrow::<AllDeadLetters>()));

  scene.publish_dead_letter(1);
  scene.publish_dropped(2);
  scene.probe.expect_message(Got::DeadLetter(1));
  scene.probe.expect_message(Got::Dropped(2));

  // Leaving the class on the classic stream leaves the other classes alone.
  let actor = scene.probe.actor_ref().to_classic();
  assert!(scene.kit.system().classic().event_stream().unsubscribe(actor, EventClass::of::<ClassicDeadLetter>()));
  scene.publish_dead_letter(3);
  scene.publish_dropped(4);
  scene.probe.expect_message(Got::Dropped(4));
}
