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

//! Negative controls of the effects the stubbed context records (#1333): an
//! expectation of another effect, or of an equal-looking behavior that is not
//! the same one, fails, and the context refuses what Pekko's refuses.

use std::{
  any::Any,
  convert::Infallible,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
};
use fraktor_testkit_typed::behavior_test_kit::{
  effect::{spawned::Spawned, Effect, WatchedWithErased},
  BehaviorTestKit, TestInbox,
};

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Spawn(String),
  Stop(ActorRef<Infallible>),
}

fn parent(child: Behavior<Infallible>) -> Behavior<Command> {
  Behaviors::receive(move |context, command: Command| {
    match command {
      | Command::Spawn(name) => {
        context.spawn(child.clone(), &name);
      },
      | Command::Stop(other) => context.stop(&other),
    }
    Behaviors::same()
  })
}

fn child() -> Behavior<Infallible> {
  Behaviors::receive(|_, message: Infallible| match message {})
}

fn fails(action: impl FnOnce()) -> bool {
  panic::catch_unwind(AssertUnwindSafe(action)).is_err()
}

#[test]
fn expecting_a_child_of_another_name_fails() {
  let child = child();
  let mut testkit = BehaviorTestKit::new(parent(child.clone()));
  testkit.run(Command::Spawn("child0".to_owned()));
  assert!(fails(|| testkit.expect_effect(&Effect::Spawned(Spawned::new(child, "child1")))));
}

#[test]
fn expecting_another_instance_of_an_equal_looking_behavior_fails() {
  let mut testkit = BehaviorTestKit::new(parent(child()));
  testkit.run(Command::Spawn("child0".to_owned()));
  assert!(fails(|| testkit.expect_effect(&Effect::Spawned(Spawned::new(child(), "child0")))));
}

#[test]
fn expecting_no_effects_after_a_spawn_fails() {
  let mut testkit = BehaviorTestKit::new(parent(child()));
  testkit.run(Command::Spawn("child0".to_owned()));
  assert!(fails(|| testkit.expect_effect(&Effect::NoEffects)));
}

#[test]
fn spawning_a_taken_name_fails_the_behavior() {
  let mut testkit = BehaviorTestKit::new(parent(child()));
  testkit.run(Command::Spawn("child0".to_owned()));
  assert!(fails(|| testkit.run(Command::Spawn("child0".to_owned()))));
}

#[test]
fn stopping_an_actor_that_is_not_a_child_records_the_stop_and_fails_the_behavior() {
  let mut testkit = BehaviorTestKit::new(parent(child()));
  let other = TestInbox::<Infallible>::named("other");
  assert!(fails(|| testkit.run(Command::Stop(other.actor_ref().clone()))));
  testkit.expect_effect(&Effect::Stopped("other".to_owned()));
}

#[test]
fn reading_a_child_with_another_message_type_fails() {
  let mut testkit = BehaviorTestKit::new(parent(child()));
  testkit.run(Command::Spawn("child0".to_owned()));
  assert!(fails(|| {
    testkit.child_inbox_named::<String>("child0");
  }));
  // The child stays readable with its own message type.
  assert!(!testkit.child_inbox_named::<Infallible>("child0").has_messages());
}

#[test]
fn anonymous_children_are_named_as_pekko_names_them() {
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(|context, count: usize| {
    for _ in 0..count {
      context.spawn_anonymous(child());
    }
    Behaviors::same()
  }));
  testkit.run(65);
  let names: Vec<String> = testkit
    .retrieve_all_effects()
    .into_iter()
    .filter_map(|effect| match effect {
      | Effect::SpawnedAnonymous(spawned) => spawned.child_ref().map(|child| child.path().name().to_owned()),
      | _ => None,
    })
    .collect();
  assert_eq!(names.first().map(String::as_str), Some("$a"));
  assert_eq!(names.get(1).map(String::as_str), Some("$b"));
  assert_eq!(names.get(63).map(String::as_str), Some("$~"));
  assert_eq!(names.get(64).map(String::as_str), Some("$ab"));
}

// What a child does while it starts at its spawn (#1361) is what its test kit
// shows when the test reads it: the messages it sent itself, its own children
// and their effects, and the messages it left for the dead letters.
#[test]
fn the_test_kit_of_a_child_takes_over_what_the_child_did_while_it_started() {
  let grandchild = child();
  let starting = Behaviors::setup({
    let grandchild = grandchild.clone();
    move |context| {
      context.self_ref().tell("to myself".to_owned());
      context.spawn(grandchild.clone(), "grandchild");
      context.send_to_dead_letters("lost".to_owned());
      Behaviors::receive_message(|_: String| Behaviors::same())
    }
  });
  let spawned = TestInbox::<ActorRef<String>>::new();
  let spawned_ref = spawned.actor_ref().clone();
  let parent = Behaviors::receive(move |context, ()| {
    spawned_ref.tell(context.spawn(starting.clone(), "starting"));
    Behaviors::same()
  });
  let mut testkit = BehaviorTestKit::new(parent);
  testkit.run(());

  let child_ref = spawned.receive_message();
  let kit = testkit.child_test_kit(&child_ref);
  kit.expect_effect(&Effect::Spawned(Spawned::new(grandchild, "grandchild")));
  assert_eq!(kit.self_inbox().receive_all(), vec!["to myself".to_owned()]);
  assert_eq!(kit.context_mut().dead_letters().receive_all(), vec!["lost".to_owned()]);
}

// Behavior.interpretSignal (Behavior.scala:309-311) runs the stop callback of a
// stopped behavior when it interprets PostStop.
#[test]
fn post_stop_signal_runs_the_stop_callback() {
  let calls = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&calls);
  let mut kit = BehaviorTestKit::new(Behaviors::stopped_with_post_stop::<String, _>(move || {
    counter.fetch_add(1, Ordering::SeqCst);
  }));
  kit.signal(&Signal::PostStop);
  assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[derive(Debug, PartialEq)]
struct ErasedWatchNotice(u32);

struct PanickingWatchNotice(u32);

impl PartialEq for PanickingWatchNotice {
  fn eq(&self, _: &Self) -> bool {
    panic!("equality boom");
  }
}

fn record_erased_watch(target: &ActorRef<Infallible>, payload: u32) -> WatchedWithErased {
  let watched = target.clone();
  let inner = Behaviors::receive(move |context, notice: ErasedWatchNotice| {
    context.watch_with(&watched, notice);
    Behaviors::same()
  });
  let outer = inner.transform_messages(|value: u32| Some(ErasedWatchNotice(value)));
  let mut kit = BehaviorTestKit::new(outer);
  kit.run(payload);
  let mut effects = kit.retrieve_all_effects();
  assert_eq!(effects.len(), 1);
  match effects.remove(0) {
    | Effect::WatchedWithErased(recorded) => recorded,
    | other => panic!("expected WatchedWithErased effect, got {other:?}"),
  }
}

fn panic_message(result: Result<(), Box<dyn Any + Send>>) -> String {
  let payload = result.expect_err("expected panic");
  if let Some(message) = payload.downcast_ref::<&'static str>() {
    (*message).to_owned()
  } else if let Some(message) = payload.downcast_ref::<String>() {
    message.clone()
  } else {
    String::new()
  }
}

#[test]
fn erased_watch_with_compares_target_and_payload_and_returns_none_for_wrong_type() {
  let target = TestInbox::<Infallible>::named("target");
  let other_target = TestInbox::<Infallible>::named("other-target");
  let recorded = record_erased_watch(target.actor_ref(), 7);

  let expected = WatchedWithErased::expected(target.actor_ref(), ErasedWatchNotice(7));
  assert_eq!(recorded.target(), target.actor_ref());
  assert_eq!(recorded, expected);
  assert_eq!(recorded, recorded.clone());
  assert_ne!(recorded, WatchedWithErased::expected(other_target.actor_ref(), ErasedWatchNotice(7)));
  assert_ne!(recorded, WatchedWithErased::expected(target.actor_ref(), ErasedWatchNotice(8)));
  assert_ne!(recorded, WatchedWithErased::expected(target.actor_ref(), 7u32));
  assert_ne!(expected, WatchedWithErased::expected(target.actor_ref(), 7u32));
  assert_eq!(recorded.with_message(|notice: &ErasedWatchNotice| notice.0), Some(7));
  assert_eq!(recorded.with_message(|_: &u32| ()), None);
  assert_eq!(recorded.with_message(|notice: &ErasedWatchNotice| notice.0), Some(7));
  assert!(format!("{recorded:?}").contains("WatchedWithErased"));
}

#[test]
fn erased_watch_with_restores_message_after_inspection_callback_panic() {
  let target = TestInbox::<Infallible>::named("target");
  let recorded = record_erased_watch(target.actor_ref(), 42);

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    recorded.with_message(|_: &ErasedWatchNotice| {
      panic!("inspection boom");
    });
  }));
  assert_eq!(panic_message(outcome), "inspection boom");
  assert_eq!(recorded.with_message(|notice: &ErasedWatchNotice| notice.0), Some(42));
}

#[test]
fn erased_watch_with_restores_messages_after_equality_panic() {
  let target = TestInbox::<Infallible>::named("target");
  let left = WatchedWithErased::expected(target.actor_ref(), PanickingWatchNotice(11));
  let right = WatchedWithErased::expected(target.actor_ref(), PanickingWatchNotice(19));

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    let _equal = left == right;
  }));
  assert_eq!(panic_message(outcome), "equality boom");
  assert_eq!(left.with_message(|notice: &PanickingWatchNotice| notice.0), Some(11));
  assert_eq!(right.with_message(|notice: &PanickingWatchNotice| notice.0), Some(19));
}

#[test]
fn erased_watch_with_reentrant_access_while_borrowed_returns_none_and_unequal() {
  let target = TestInbox::<Infallible>::named("target");
  let left = WatchedWithErased::expected(target.actor_ref(), ErasedWatchNotice(5));
  let right = WatchedWithErased::expected(target.actor_ref(), ErasedWatchNotice(5));

  let observed = left.with_message(|notice: &ErasedWatchNotice| {
    let reentrant_read = left.with_message(|inner: &ErasedWatchNotice| inner.0);
    let left_eq_right = left == right;
    let right_eq_left = right == left;
    (notice.0, reentrant_read, left_eq_right, right_eq_left)
  });
  assert_eq!(observed, Some((5, None, false, false)));
  assert_eq!(left, right);
  assert_eq!(left.with_message(|notice: &ErasedWatchNotice| notice.0), Some(5));
}
