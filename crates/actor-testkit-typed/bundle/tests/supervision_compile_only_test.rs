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
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/supervision/SupervisionCompileOnlyTest.java`.
//!
//! Upstream only compiles its methods. The port runs each behavior and makes
//! it fail, so that the test observes what its strategy does. Handlers match
//! on their message themselves where upstream uses a builder. A handler fails
//! with a typed `Err`, or with a panic where upstream's array access throws.

use std::{error::Error, fmt, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// `IllegalStateException`.
#[derive(Debug)]
struct IllegalStateError;

impl fmt::Display for IllegalStateError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("illegal state")
  }
}

impl Error for IllegalStateError {}

/// `IllegalArgumentException`.
#[derive(Debug)]
struct IllegalArgumentError;

impl fmt::Display for IllegalArgumentError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("illegal argument")
  }
}

impl Error for IllegalArgumentError {}

/// `Counter.Got` (SupervisionCompileOnlyTest.java:35-41).
#[derive(Debug, PartialEq)]
struct Got(i32);

/// `Counter.Command` (SupervisionCompileOnlyTest.java:23-33).
enum Command {
  Increase,
  Get(ActorRef<Got>),
  /// Not in upstream: fails the counter, so that its supervisor acts.
  Fail,
}

/// `Counter.create` (SupervisionCompileOnlyTest.java:44-46).
fn create_counter() -> Behavior<Command> {
  Behaviors::supervise(counter(1)).on_failure_any(SupervisorStrategy::restart())
}

/// `Counter.counter` (SupervisionCompileOnlyTest.java:50-64).
fn counter(current_value: i32) -> Behavior<Command> {
  Behaviors::try_receive_message(move |command: Command| match command {
    | Command::Increase => Ok(counter(current_value + 1)),
    | Command::Get(reply_to) => {
      reply_to.tell(Got(current_value));
      Ok(Behaviors::same())
    },
    | Command::Fail => Err(ActorError::from(IllegalStateError)),
  })
}

// `Counter` (SupervisionCompileOnlyTest.java:22-65).
#[test]
fn a_counter_restarts_with_its_initial_value() {
  let kit = ActorTestKit::new("SupervisionCompileOnlyTest");
  let got = kit.create_test_probe::<Got>();
  let counter = kit.spawn(create_counter());

  counter.tell(Command::Increase);
  counter.tell(Command::Get(got.actor_ref().clone()));
  got.expect_message(Got(2));

  counter.tell(Command::Fail);
  counter.tell(Command::Get(got.actor_ref().clone()));
  got.expect_message(Got(1));
}

/// Stands for upstream's `behavior`, which is empty
/// (SupervisionCompileOnlyTest.java:69): counts its messages and tells
/// `counts` the number, and fails on `state` and `argument`.
fn counting(counts: ActorRef<usize>, count: usize) -> Behavior<String> {
  Behaviors::try_receive_message(move |message: String| match message.as_str() {
    | "state" => Err(ActorError::from(IllegalStateError)),
    | "argument" => Err(ActorError::from(IllegalArgumentError)),
    | _ => {
      counts.tell(count + 1);
      Ok(counting(counts.clone(), count + 1))
    },
  })
}

// `supervision` (SupervisionCompileOnlyTest.java:71-95).
#[test]
fn supervision_applies_the_strategy_of_the_failure() {
  let kit = ActorTestKit::new("SupervisionCompileOnlyTest");
  let counts = kit.create_test_probe::<usize>();
  let behavior = || counting(counts.actor_ref().clone(), 0);
  let count_twice = |actor: &ActorRef<String>| {
    actor.tell(String::from("count"));
    actor.tell(String::from("count"));
    assert_eq!(counts.receive_messages(2), [1, 2]);
  };
  let fail_then_count = |actor: &ActorRef<String>| {
    actor.tell(String::from("state"));
    actor.tell(String::from("count"));
    counts.receive_message()
  };

  // restart
  let restarted =
    kit.spawn(Behaviors::supervise(behavior()).on_failure::<IllegalStateError>(SupervisorStrategy::restart()));
  count_twice(&restarted);
  assert_eq!(fail_then_count(&restarted), 1, "a restart starts from the initial behavior");
  restarted.tell(String::from("argument"));
  counts.expect_terminated(&restarted);

  // resume
  let resumed =
    kit.spawn(Behaviors::supervise(behavior()).on_failure::<IllegalStateError>(SupervisorStrategy::resume()));
  count_twice(&resumed);
  assert_eq!(fail_then_count(&resumed), 3, "a resumed actor keeps its behavior");

  // restart-limit
  let within_time_range = kit.test_kit_settings().dilated(Duration::from_secs(10));
  let limited = kit.spawn(
    Behaviors::supervise(behavior())
      .on_failure::<IllegalStateError>(SupervisorStrategy::restart().with_limit(10, within_time_range)),
  );
  for restart in 1..=10 {
    assert_eq!(fail_then_count(&limited), 1, "restart {restart}");
  }
  limited.tell(String::from("state"));
  counts.expect_terminated(&limited);

  // multiple
  let multiple = kit.spawn(
    Behaviors::supervise(behavior())
      .on_failure::<IllegalStateError>(SupervisorStrategy::restart())
      .on_failure::<IllegalArgumentError>(SupervisorStrategy::stop()),
  );
  count_twice(&multiple);
  assert_eq!(fail_then_count(&multiple), 1);
  multiple.tell(String::from("argument"));
  counts.expect_terminated(&multiple);
}

/// What a child tells the test.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ChildEvent {
  Size(String, usize),
  Stopped(String),
}

fn size(child: &str, size: usize) -> ChildEvent {
  ChildEvent::Size(child.to_owned(), size)
}

fn stopped(child: &str) -> ChildEvent {
  ChildEvent::Stopped(child.to_owned())
}

/// `child` (SupervisionCompileOnlyTest.java:98-100), which also tells
/// `events` its size and its stop.
fn child(events: ActorRef<ChildEvent>, size: usize) -> Behavior<String> {
  let on_signal = events.clone();
  Behaviors::receive_with_signal(
    move |context: &mut dyn ActorContext<String>, message: String| {
      let size = size + message.len();
      events.tell(ChildEvent::Size(context.self_ref().path().name().to_owned(), size));
      child(events.clone(), size)
    },
    move |context: &mut dyn ActorContext<String>, signal| {
      if matches!(signal, Signal::PostStop) {
        on_signal.tell(ChildEvent::Stopped(context.self_ref().path().name().to_owned()));
      }
      Behaviors::same()
    },
  )
}

/// The message handling of both parents: fails on a message without two parts.
///
/// `split_whitespace` finds no part in `" "`, as Java's `" ".split(" ")` does,
/// so that message fails the parent before it tells a child anything.
fn tell_children(child1: ActorRef<String>, child2: ActorRef<String>) -> Behavior<String> {
  Behaviors::receive_message(move |message: String| {
    // message handling that might throw an exception
    let parts: Vec<&str> = message.split_whitespace().collect();
    child1.tell(parts[0].to_owned());
    child2.tell(parts[1].to_owned());
    Behaviors::same()
  })
}

/// `parent` (SupervisionCompileOnlyTest.java:102-119).
fn parent(events: ActorRef<ChildEvent>) -> Behavior<String> {
  Behaviors::supervise(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let child1 = context.spawn(child(events.clone(), 0), "child1");
    let child2 = context.spawn(child(events.clone(), 0), "child2");
    tell_children(child1, child2)
  }))
  .on_failure_any(SupervisorStrategy::restart())
}

/// `parent2` (SupervisionCompileOnlyTest.java:124-142).
fn parent2(events: ActorRef<ChildEvent>) -> Behavior<String> {
  Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let child1 = context.spawn(child(events.clone(), 0), "child1");
    let child2 = context.spawn(child(events.clone(), 0), "child2");
    // supervision strategy inside the setup to not recreate children on restart
    Behaviors::supervise(tell_children(child1, child2))
      .on_failure_any(SupervisorStrategy::restart().with_stop_children(false))
  })
}

/// Sends the parent two parts, fails it, sends it two more parts, and returns
/// the events of its children, `count` of them after the failure.
fn child_events(parent: fn(ActorRef<ChildEvent>) -> Behavior<String>, count: usize) -> Vec<ChildEvent> {
  let kit = ActorTestKit::new("SupervisionCompileOnlyTest");
  let events = kit.create_test_probe::<ChildEvent>();
  let parent = kit.spawn(parent(events.actor_ref().clone()));
  parent.tell(String::from("ab cde"));
  let mut before = events.receive_messages(2);
  before.sort_unstable();
  assert_eq!(before, [size("child1", 2), size("child2", 3)]);

  parent.tell(String::from(" "));
  parent.tell(String::from("a b"));
  let mut after = events.receive_messages(count);
  events.expect_no_message();
  after.sort_unstable();
  after
}

// `parent` (SupervisionCompileOnlyTest.java:102-119).
#[test]
fn a_restart_stops_and_recreates_the_children() {
  assert_eq!(child_events(parent, 4), [size("child1", 1), size("child2", 1), stopped("child1"), stopped("child2")]);
}

// `parent2` (SupervisionCompileOnlyTest.java:124-142).
#[test]
fn a_restart_without_stop_children_keeps_the_children() {
  assert_eq!(child_events(parent2, 2), [size("child1", 3), size("child2", 4)]);
}

/// What the resource tells the test.
#[derive(Debug, PartialEq)]
enum ResourceEvent {
  Claimed,
  Processed(Vec<String>),
  Closed,
}

/// `Resource` (SupervisionCompileOnlyTest.java:146-150).
struct Resource(ActorRef<ResourceEvent>);

impl Resource {
  /// `claimResource` (SupervisionCompileOnlyTest.java:152-154).
  fn claim(events: ActorRef<ResourceEvent>) -> Self {
    events.tell(ResourceEvent::Claimed);
    Self(events)
  }

  fn close(&self) {
    self.0.tell(ResourceEvent::Closed);
  }

  fn process(&self, parts: &[&str]) -> Result<(), ActorError> {
    if parts.is_empty() {
      return Err(ActorError::from(IllegalStateError));
    }
    self.0.tell(ResourceEvent::Processed(parts.iter().map(|part| (*part).to_owned()).collect()));
    Ok(())
  }
}

/// `prerestartBehavior` (SupervisionCompileOnlyTest.java:156-188).
fn prerestart_behavior(events: ActorRef<ResourceEvent>) -> Behavior<String> {
  Behaviors::supervise(Behaviors::setup(move |_: &mut dyn ActorContext<String>| {
    Behaviors::try_receive_mut_with_signal(
      Resource::claim(events.clone()),
      |resource: &mut Resource, _: &mut dyn ActorContext<String>, message: String| {
        // message handling that might throw an exception
        let parts: Vec<&str> = message.split_whitespace().collect();
        resource.process(&parts)?;
        Ok(Behaviors::same())
      },
      |resource: &mut Resource, _: &mut dyn ActorContext<String>, signal: &Signal| match signal {
        | Signal::PreRestart => {
          resource.close();
          Ok(Behaviors::same())
        },
        | Signal::PostStop => {
          resource.close();
          Ok(Behaviors::same())
        },
        | _ => Ok(Behaviors::unhandled()),
      },
    )
  }))
  .on_failure_any(SupervisorStrategy::restart())
}

// `prerestartBehavior` (SupervisionCompileOnlyTest.java:156-188).
#[test]
fn a_resource_is_closed_before_a_restart_and_after_the_stop() {
  let kit = ActorTestKit::new("SupervisionCompileOnlyTest");
  let events = kit.create_test_probe::<ResourceEvent>();
  let actor = kit.spawn(prerestart_behavior(events.actor_ref().clone()));
  let processed = || ResourceEvent::Processed(vec![String::from("a"), String::from("b")]);

  actor.tell(String::from("a b"));
  events.expect_message(ResourceEvent::Claimed);
  events.expect_message(processed());

  actor.tell(String::from(" "));
  events.expect_message(ResourceEvent::Closed);
  events.expect_message(ResourceEvent::Claimed);
  actor.tell(String::from("a b"));
  events.expect_message(processed());

  kit.stop(&actor);
  events.expect_message(ResourceEvent::Closed);
  events.expect_no_message();
}
