// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/FSMDocTest.java`.
//!
//! Upstream only compiles its `Buncher`. The port runs it on a real system,
//! with a manual clock for the state timeout. Upstream queues any `Object`;
//! the port queues `i32`.

use std::time::Duration;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
  eventstream::UnhandledMessage,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, ManualTime};

const STATE_TIMEOUT: Duration = Duration::from_secs(1);

/// `Buncher.Event` (`FSMDocTest.java:32-56`).
#[derive(Clone, Debug, PartialEq)]
enum Event {
  SetTarget(ActorRef<Batch>),
  Timeout,
  Flush,
  Queue(Queue),
}

#[derive(Clone, Debug, PartialEq)]
struct Queue(i32);

/// `Buncher.Todo` (`FSMDocTest.java:63-93`).
#[derive(Clone)]
struct Todo {
  target: ActorRef<Batch>,
  queue: Vec<Queue>,
}

impl Todo {
  fn add_element(&self, element: Queue) -> Self {
    let mut queue = self.queue.clone();
    queue.push(element);
    self.copy(queue)
  }

  fn copy(&self, queue: Vec<Queue>) -> Self {
    Self { target: self.target.clone(), queue }
  }
}

/// `Buncher.Batch` (`FSMDocTest.java:95-134`). It holds the `Queue` events
/// themselves, as upstream adds the message and not its `obj` (`:155`, `:165`).
#[derive(Debug, PartialEq)]
struct Batch(Vec<Queue>);

/// `Buncher.uninitialized` (`FSMDocTest.java:146-151`).
fn uninitialized() -> Behavior<Event> {
  Behaviors::receive_message_partial(|message| match message {
    | Event::SetTarget(target) => PartialReceive::Handled(idle(Todo { target, queue: Vec::new() })),
    | other => PartialReceive::Unhandled(other),
  })
}

/// `Buncher.idle` (`FSMDocTest.java:153-157`).
fn idle(data: Todo) -> Behavior<Event> {
  Behaviors::receive_message_partial(move |message| match message {
    | Event::Queue(queue) => PartialReceive::Handled(active(data.add_element(queue))),
    | other => PartialReceive::Unhandled(other),
  })
}

/// `Buncher.active` (`FSMDocTest.java:159-170`).
fn active(data: Todo) -> Behavior<Event> {
  Behaviors::with_timers(move |timers| {
    // State timeouts done with withTimers
    timers.start_single_timer("Timeout", Event::Timeout, STATE_TIMEOUT).expect("the scheduler takes the timer");
    let data = data.clone();
    Behaviors::receive_message_partial(move |message| match message {
      | Event::Queue(queue) => PartialReceive::Handled(active(data.add_element(queue))),
      | Event::Flush | Event::Timeout => PartialReceive::Handled(active_on_flush_or_timeout(&data)),
      | other => PartialReceive::Unhandled(other),
    })
  })
}

/// `Buncher.activeOnFlushOrTimeout` (`FSMDocTest.java:172-175`).
fn active_on_flush_or_timeout(data: &Todo) -> Behavior<Event> {
  data.target.tell(Batch(data.queue.clone()));
  idle(data.copy(Vec::new()))
}

/// A `Buncher` on a system whose clock stands still until a test moves it.
struct Fixture {
  kit: ActorTestKit,
  time: ManualTime,
  buncher: ActorRef<Event>,
  target: TestProbe<Batch>,
  unhandled: TestProbe<UnhandledMessage>,
}

impl Fixture {
  fn new() -> Self {
    let kit = ActorTestKit::with_setup("FSMDocTest", ManualTime::config());
    Self {
      time: ManualTime::from_system(kit.system()),
      buncher: kit.spawn(uninitialized()),
      target: kit.create_test_probe(),
      unhandled: kit.create_unhandled_message_probe(),
      kit,
    }
  }

  fn queue(&self, items: impl IntoIterator<Item = i32>) {
    for item in items {
      self.buncher.tell(Event::Queue(Queue(item)));
    }
  }

  fn expect_batch<const N: usize>(&self, items: [i32; N]) {
    self.target.expect_message(Batch(items.map(Queue).to_vec()));
  }

  fn expect_unhandled(&self, event: &Event) {
    assert_eq!(self.unhandled.receive_message().with_message(Event::clone).as_ref(), Some(event));
  }

  fn set_target(&self) -> Event {
    Event::SetTarget(self.target.actor_ref().clone())
  }
}

// `active` on `Flush` (FSMDocTest.java:166), and `idle` with an empty queue
// after it (FSMDocTest.java:174).
#[test]
fn a_flush_sends_the_events_queued_since_the_last_batch() {
  let mut fixture = Fixture::new();
  fixture.buncher.tell(fixture.set_target());
  fixture.queue([42, 43]);
  fixture.buncher.tell(Event::Flush);
  fixture.expect_batch([42, 43]);

  fixture.queue([44]);
  fixture.buncher.tell(Event::Flush);
  fixture.expect_batch([44]);
  fixture.kit.shutdown_test_kit();
}

// `active` on `Timeout` (FSMDocTest.java:167). Each `Queue` enters `active`
// again and starts the timer of the same key anew (FSMDocTest.java:163-165).
#[test]
fn a_batch_goes_out_one_second_after_the_last_event() {
  let mut fixture = Fixture::new();
  let almost = STATE_TIMEOUT - Duration::from_millis(1);
  fixture.buncher.tell(fixture.set_target());
  fixture.queue([1]);
  fixture.time.expect_no_message_for(almost, &fixture.target);
  fixture.queue([2]);
  fixture.time.expect_no_message_for(almost, &fixture.target);
  fixture.time.time_passes(Duration::from_millis(1));
  fixture.expect_batch([1, 2]);
  fixture.kit.shutdown_test_kit();
}

// Each state handles only its own events (FSMDocTest.java:147-150, :154-156,
// :164-168). A flush leaves the timer running, as the timers belong to the actor
// and not to a behavior (TimerSchedulerImpl.scala:43-47).
#[test]
fn an_event_that_the_state_does_not_take_is_unhandled() {
  let mut fixture = Fixture::new();
  let queue = Event::Queue(Queue(0));
  for event in [queue, Event::Flush] {
    fixture.buncher.tell(event.clone());
    fixture.expect_unhandled(&event);
  }

  let set_target = fixture.set_target();
  fixture.buncher.tell(set_target.clone());
  for event in [Event::Flush, set_target.clone()] {
    fixture.buncher.tell(event.clone());
    fixture.expect_unhandled(&event);
  }

  fixture.queue([1]);
  fixture.buncher.tell(set_target.clone());
  fixture.expect_unhandled(&set_target);
  fixture.buncher.tell(Event::Flush);
  fixture.expect_batch([1]);
  fixture.time.time_passes(STATE_TIMEOUT);
  fixture.expect_unhandled(&Event::Timeout);
  fixture.target.expect_no_message();
  fixture.kit.shutdown_test_kit();
}
