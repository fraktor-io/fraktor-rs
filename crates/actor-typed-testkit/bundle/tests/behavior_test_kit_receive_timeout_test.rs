// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The receive timeout in the synchronous context of a `BehaviorTestKit`
//! (#2625). Pekko's `BehaviorTestKit` runs the behavior in an
//! `EffectfulActorContext`, which records `Effect.ReceiveTimeoutSet` and
//! `Effect.ReceiveTimeoutCancelled` (`EffectfulActorContext.scala:150-157`)
//! and sends nothing, since no time passes in the stubbed context.

use std::time::Duration;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::behavior_test_kit::{
  effect::{Effect, ReceiveTimeoutSet},
  BehaviorTestKit, TestInbox,
};

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Set(Duration),
  Cancel,
  Timeout,
}

fn behavior() -> Behavior<Command> {
  Behaviors::receive(|context, command: Command| {
    match command {
      | Command::Set(timeout) => context.set_receive_timeout(timeout, Command::Timeout),
      | Command::Cancel => context.cancel_receive_timeout(),
      | Command::Timeout => {},
    }
    Behaviors::same()
  })
}

#[test]
fn setting_a_receive_timeout_records_the_duration_and_the_message_and_sends_nothing() {
  let timeout = Duration::from_secs(3);
  let mut testkit = BehaviorTestKit::new(behavior());
  testkit.run(Command::Set(timeout));
  testkit.expect_effect(&Effect::ReceiveTimeoutSet(ReceiveTimeoutSet::new(timeout, Command::Timeout)));
  assert!(!testkit.self_inbox().has_messages());
}

#[test]
fn cancelling_the_receive_timeout_records_the_cancellation() {
  let mut testkit = BehaviorTestKit::new(behavior());
  testkit.run(Command::Set(Duration::from_secs(3)));
  testkit.run(Command::Cancel);
  let effects = testkit.retrieve_all_effects();
  assert_eq!(effects.len(), 2);
  assert_eq!(effects[1], Effect::ReceiveTimeoutCancelled);
}

#[test]
fn a_nested_behavior_of_another_message_type_records_its_own_message() {
  let inner = Behaviors::receive(|context, message: u32| {
    if message == 0 {
      context.set_receive_timeout(Duration::from_secs(1), 42_u32);
    }
    Behaviors::same()
  });
  let outer: Behavior<String> = inner.transform_messages(|text: String| text.parse::<u32>().ok());
  let mut testkit = BehaviorTestKit::new(outer);
  testkit.run(String::from("0"));
  let set = testkit.expect_effect_matching(|effect| match effect {
    | Effect::ReceiveTimeoutSet(set) => Some((set.duration(), set.message_as::<u32>().copied())),
    | _ => None,
  });
  assert_eq!(set, (Duration::from_secs(1), Some(42)));
}

/// Runs a nested `u32` behavior under a `String` test kit, which sets its
/// timeout once for each message, and returns the effects it recorded.
fn nested_effects(messages: &[&str]) -> Vec<Effect<String>> {
  let inner = Behaviors::receive(|context, message: u32| {
    context.set_receive_timeout(Duration::from_secs(1), message);
    Behaviors::same()
  });
  let mut testkit = BehaviorTestKit::new(inner.transform_messages(|text: String| text.parse::<u32>().ok()));
  for message in messages {
    testkit.run((*message).to_owned());
  }
  testkit.retrieve_all_effects()
}

fn receive_timeout_set(effect: &Effect<String>) -> &ReceiveTimeoutSet<String> {
  match effect {
    | Effect::ReceiveTimeoutSet(set) => set,
    | other => panic!("expected a receive timeout, got {other:?}"),
  }
}

#[test]
fn a_nested_message_of_another_type_matches_by_its_duration_and_value() {
  let effects = nested_effects(&["42", "42", "7"]);
  let (first, second, other) =
    (receive_timeout_set(&effects[0]), receive_timeout_set(&effects[1]), receive_timeout_set(&effects[2]));
  assert!(first.matches(Duration::from_secs(1), &42_u32));
  assert!(second.matches(Duration::from_secs(1), &42_u32));
  assert!(!other.matches(Duration::from_secs(1), &42_u32));
  assert!(other.matches(Duration::from_secs(1), &7_u32));
  assert!(!first.matches(Duration::from_secs(2), &42_u32));
  assert!(!first.matches(Duration::from_secs(1), &42_u64));
  assert!(!first.matches(Duration::from_secs(1), &String::from("42")));
}

#[test]
fn a_message_of_the_outer_type_matches_by_its_duration_and_value() {
  let set = ReceiveTimeoutSet::new(Duration::from_secs(1), String::from("42"));
  assert!(set.matches(Duration::from_secs(1), &String::from("42")));
  assert!(!set.matches(Duration::from_secs(1), &String::from("7")));
  assert!(!set.matches(Duration::from_secs(2), &String::from("42")));
  assert!(!set.matches(Duration::from_secs(1), &42_u32));
}

#[test]
fn receive_timeout_effects_compare_as_an_equivalence() {
  let observed = nested_effects(&["42", "42"]);
  let mut effects = vec![
    observed[0].clone(),
    observed[0].clone(),
    observed[1].clone(),
    Effect::ReceiveTimeoutSet(ReceiveTimeoutSet::new(Duration::from_secs(1), String::from("42"))),
    Effect::ReceiveTimeoutSet(ReceiveTimeoutSet::new(Duration::from_secs(1), String::from("42"))),
    Effect::ReceiveTimeoutSet(ReceiveTimeoutSet::new(Duration::from_secs(1), String::from("7"))),
    Effect::ReceiveTimeoutSet(ReceiveTimeoutSet::new(Duration::from_secs(2), String::from("42"))),
    Effect::ReceiveTimeoutCancelled,
  ];
  effects.extend(observed);
  for a in &effects {
    assert_eq!(a, a, "reflexive");
    for b in &effects {
      assert_eq!(a == b, b == a, "symmetric");
      for c in &effects {
        assert!(!(a == b && b == c) || a == c, "transitive");
      }
    }
  }
  // A recording of an erased message equals itself and its copies only.
  assert_eq!(effects[0], effects[1]);
  assert_ne!(effects[0], effects[2]);
  assert_eq!(effects[3], effects[4]);
  assert_ne!(effects[3], effects[5]);
  assert_ne!(effects[3], effects[6]);
}

/// A parent that spawns `child` as "child" and hands its reference to `spawned`.
fn spawning<U: Send + 'static>(child: Behavior<U>, spawned: ActorRef<ActorRef<U>>) -> Behavior<()> {
  Behaviors::receive(move |context, ()| {
    spawned.tell(context.spawn(child.clone(), "child"));
    Behaviors::same()
  })
}

#[test]
fn a_child_that_sets_a_timeout_while_it_starts_hands_its_own_message_over_typed() {
  let child = Behaviors::setup(|context| {
    context.set_receive_timeout(Duration::from_secs(2), 5_u32);
    Behaviors::receive_message(|_: u32| Behaviors::same())
  });
  let spawned = TestInbox::<ActorRef<u32>>::new();
  let mut testkit = BehaviorTestKit::new(spawning(child, spawned.actor_ref().clone()));
  testkit.run(());
  let child_ref = spawned.receive_message();
  let kit = testkit.child_test_kit(&child_ref);
  kit.expect_effect(&Effect::ReceiveTimeoutSet(ReceiveTimeoutSet::new(Duration::from_secs(2), 5_u32)));
}

#[test]
fn a_child_whose_nested_behavior_sets_a_timeout_while_it_starts_keeps_the_message_erased() {
  let inner = Behaviors::setup(|context| {
    context.set_receive_timeout(Duration::from_secs(2), 5_u32);
    Behaviors::receive_message(|_: u32| Behaviors::same())
  });
  let child: Behavior<String> = inner.transform_messages(|text: String| text.parse::<u32>().ok());
  let spawned = TestInbox::<ActorRef<String>>::new();
  let mut testkit = BehaviorTestKit::new(spawning(child, spawned.actor_ref().clone()));
  testkit.run(());
  let child_ref = spawned.receive_message();
  let kit = testkit.child_test_kit(&child_ref);
  let set = kit.expect_effect_matching(|effect| match effect {
    | Effect::ReceiveTimeoutSet(set) => Some((set.duration(), set.message_as::<u32>().copied())),
    | _ => None,
  });
  assert_eq!(set, (Duration::from_secs(2), Some(5)));
}
