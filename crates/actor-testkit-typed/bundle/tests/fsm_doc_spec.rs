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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/FSMDocSpec.scala`
//! (1 case).
//!
//! The original queues `Any` and the case sends numbers, so the port queues
//! `i32`.

use std::time::Duration;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// `Buncher.Event` (`FSMDocSpec.scala:33-38`).
#[derive(Clone)]
enum Event {
  SetTarget(ActorRef<Batch>),
  Queue(i32),
  Flush,
  Timeout,
}

/// `Buncher.Data` (`FSMDocSpec.scala:41-44`).
#[derive(Clone)]
enum Data {
  Uninitialized,
  Todo(Todo),
}

#[derive(Clone)]
struct Todo {
  target: ActorRef<Batch>,
  queue: Vec<i32>,
}

impl Todo {
  fn queued(&self, item: i32) -> Self {
    let mut queue = self.queue.clone();
    queue.push(item);
    Self { target: self.target.clone(), queue }
  }
}

#[derive(Debug, PartialEq)]
struct Batch(Vec<i32>);

/// `Buncher.apply` (`FSMDocSpec.scala:53`).
fn buncher() -> Behavior<Event> {
  idle(Data::Uninitialized)
}

/// `Buncher.idle` (`FSMDocSpec.scala:55-64`).
fn idle(data: Data) -> Behavior<Event> {
  Behaviors::receive_message(move |message| match (message, &data) {
    | (Event::SetTarget(target), Data::Uninitialized) => idle(Data::Todo(Todo { target, queue: Vec::new() })),
    | (Event::Queue(item), Data::Todo(todo)) => active(todo.queued(item)),
    | _ => Behaviors::unhandled(),
  })
}

/// `Buncher.active` (`FSMDocSpec.scala:66-77`).
fn active(data: Todo) -> Behavior<Event> {
  Behaviors::with_timers(move |timers| {
    // instead of FSM state timeout
    timers
      .start_single_timer("Timeout", Event::Timeout, Duration::from_secs(1))
      .expect("the scheduler takes the timer");
    let data = data.clone();
    Behaviors::receive_message_partial(move |message| match message {
      | Event::Flush | Event::Timeout => {
        data.target.tell(Batch(data.queue.clone()));
        PartialReceive::Handled(idle(Data::Todo(Todo { target: data.target.clone(), queue: Vec::new() })))
      },
      | Event::Queue(item) => PartialReceive::Handled(active(data.queued(item))),
      | other => PartialReceive::Unhandled(other),
    })
  })
}

// "FSMDocSpec" must "work" (FSMDocSpec.scala:90-103).
#[test]
fn fsm_doc_spec_must_work() {
  let kit = ActorTestKit::new("FSMDocSpec");
  let buncher = kit.spawn(buncher());
  let probe = kit.create_test_probe::<Batch>();
  buncher.tell(Event::SetTarget(probe.actor_ref().clone()));
  buncher.tell(Event::Queue(42));
  buncher.tell(Event::Queue(43));
  probe.expect_message(Batch(vec![42, 43]));
  buncher.tell(Event::Queue(44));
  buncher.tell(Event::Flush);
  buncher.tell(Event::Queue(45));
  probe.expect_message(Batch(vec![44]));
  probe.expect_message(Batch(vec![45]));
}
