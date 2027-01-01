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

//! The test kit of a child whose behavior is under `transform_messages` (#4062). The inner behavior has
//! recorded messages of its own type before the test reads the child. Pekko compares the reference and
//! returns the test kit (`StubbedActorContext.scala:205-209`), and the effects hold the messages as they
//! are (`EffectfulActorContext.scala:138-209`).

use std::{any::Any, sync::Arc, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  timer::TimerKey,
};
use fraktor_testkit_typed::behavior_test_kit::{
  effect::{Effect, ReceiveTimeoutSet, TimerScheduled, WatchedWithErased},
  BehaviorTestKit, TestInbox,
};

const SECOND: Duration = Duration::from_secs(1);

/// A message of the inner behavior. The child takes `String`.
#[derive(Clone, Debug, PartialEq)]
struct Inner(u32);

/// A kit whose behavior has spawned `child`, and the reference of this child.
fn parent_of<U: Send + 'static>(child: Behavior<U>) -> (BehaviorTestKit<()>, ActorRef<U>) {
  let spawned = TestInbox::<ActorRef<U>>::new();
  let told = spawned.actor_ref().clone();
  let kit = BehaviorTestKit::new(Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    told.tell(context.spawn(child.clone(), "child"));
    Behaviors::empty()
  }));
  (kit, spawned.receive_message())
}

/// A child for texts around a behavior for [`Inner`], which has run `start`.
fn transformed(start: impl Fn(&mut dyn ActorContext<Inner>) + Send + Sync + 'static) -> Behavior<String> {
  let inner = Behaviors::setup(move |context: &mut dyn ActorContext<Inner>| {
    start(context);
    Behaviors::receive(|context, Inner(number): Inner| {
      context.log().info(&format!("inner {number}"));
      Behaviors::same()
    })
  });
  inner.transform_messages(|text: String| text.parse().ok().map(Inner))
}

fn timer_of(effect: &Effect<String>) -> &TimerScheduled<String> {
  match effect {
    | Effect::TimerScheduled(timer) => timer,
    | other => panic!("expected a timer, got {other:?}"),
  }
}

#[test]
fn watching_with_an_inner_message_is_an_effect_of_the_child() {
  let target = TestInbox::<u32>::named("watched").actor_ref().clone();
  let watched = target.clone();
  let (mut kit, child) = parent_of(transformed(move |context| context.watch_with(&watched, Inner(7))));

  let effects = kit.child_test_kit(&child).retrieve_all_effects();
  let expected = |number| WatchedWithErased::expected(&target.to_nothing(), Inner(number));
  assert_eq!(effects, [Effect::WatchedWithErased(expected(7))]);
  assert_eq!([Effect::<String>::WatchedWithErased(expected(7))], effects[..]);
  assert_ne!(effects, [Effect::WatchedWithErased(expected(8))]);
}

#[test]
fn watching_with_a_message_of_the_child_stays_typed() {
  let target = TestInbox::<u32>::named("watched").actor_ref().clone();
  let watched = target.clone();
  let (mut kit, child) = parent_of(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    context.watch_with(&watched, "gone".to_owned());
    Behaviors::empty()
  }));
  kit.child_test_kit(&child).expect_effect(&Effect::WatchedWith(target.to_nothing(), "gone".to_owned()));
}

#[test]
fn an_inner_receive_timeout_is_an_effect_of_the_child() {
  let (mut kit, child) = parent_of(transformed(|context| context.set_receive_timeout(SECOND, Inner(7))));

  let effects = kit.child_test_kit(&child).retrieve_all_effects();
  let [Effect::ReceiveTimeoutSet(set)] = &effects[..] else { panic!("one receive timeout, got {effects:?}") };
  assert!(set.matches(SECOND, &Inner(7)));
  assert_ne!(*set, ReceiveTimeoutSet::new(SECOND, "7".to_owned()));
}

#[test]
fn a_receive_timeout_of_the_child_stays_typed() {
  let (mut kit, child) = parent_of(Behaviors::setup(|context: &mut dyn ActorContext<String>| {
    context.set_receive_timeout(SECOND, "late".to_owned());
    Behaviors::empty()
  }));
  let set = kit.child_test_kit(&child).expect_effect_matching(|effect| match effect {
    | Effect::ReceiveTimeoutSet(set) => Some(set.clone()),
    | _ => None,
  });
  assert_eq!(set.message(), "late");
  assert_eq!(set.message_as::<String>().map(String::as_str), Some("late"));
  assert_eq!(format!("{set:?}"), format!("{:?}", ReceiveTimeoutSet::new(SECOND, "late".to_owned())));
}

#[test]
fn an_inner_timer_is_an_effect_of_the_child_and_sends_to_the_inner_behavior() {
  let (mut kit, child) = parent_of(transformed(|context| {
    context.timer_scheduler().start_single_timer("k", Inner(7), SECOND).expect("the kit takes the timer");
  }));

  let child_kit = kit.child_test_kit(&child);
  let effects = child_kit.retrieve_all_effects();
  assert_eq!(effects.len(), 1, "{effects:?}");
  let timer = timer_of(&effects[0]);
  assert_eq!((timer.key(), timer.delay(), timer.overriding()), (&TimerKey::from("k"), SECOND, false));
  assert_eq!(timer.msg_as::<Inner>(), Some(&Inner(7)));
  assert_eq!(timer.msg_as::<String>(), None);

  timer.send();
  child_kit.run_one();
  assert_eq!(child_kit.log_entries()[0].message(), "inner 7");
}

/// The scheduler that the inner behavior took as it started records into the test kit of the child.
#[test]
fn an_inner_timer_that_starts_after_the_test_has_read_the_child_is_an_effect_of_the_child() {
  let inner = Behaviors::with_timers(|timers| {
    Behaviors::receive_message(move |message: Inner| {
      timers.start_single_timer("k", message, SECOND).expect("the kit takes the timer");
      Behaviors::same()
    })
  });
  let (mut kit, child) = parent_of(inner.transform_messages(|text: String| text.parse().ok().map(Inner)));

  let child_kit = kit.child_test_kit(&child);
  child_kit.run("7".to_owned());
  child_kit.run("8".to_owned());
  let effects = child_kit.retrieve_all_effects();
  let timers: Vec<_> =
    effects.iter().map(timer_of).map(|timer| (timer.msg_as::<Inner>(), timer.overriding())).collect();
  assert_eq!(timers, [(Some(&Inner(7)), false), (Some(&Inner(8)), true)]);
}

/// The texts and the [`Inner`] messages that `kit` shows as unhandled, in its order.
fn unhandled_of<T: Send + 'static>(kit: &BehaviorTestKit<T>) -> Vec<String> {
  let shown = |message: &(dyn Any + Send)| match (message.downcast_ref::<String>(), message.downcast_ref::<Inner>()) {
    | (Some(text), _) => text.clone(),
    | (_, Some(inner)) => format!("{inner:?}"),
    | _ => panic!("neither a text nor an inner message"),
  };
  kit.context().unhandled_messages_any().map(shown).collect()
}

/// Leaves `text` unhandled, and a number in it as an [`Inner`] message of a behavior under `transform_messages`.
fn leave_unhandled(context: &mut dyn ActorContext<String>, text: &str) {
  if text.parse::<u32>().is_err() {
    return context.on_unhandled(text.to_owned());
  }
  let inner = Behaviors::receive(|context: &mut dyn ActorContext<Inner>, message| {
    context.on_unhandled(message);
    Behaviors::same()
  });
  drop(context.delegate(inner.transform_messages(|text: String| text.parse().ok().map(Inner)), text.to_owned()));
}

fn leaves_unhandled() -> Behavior<String> {
  Behaviors::receive(|context: &mut dyn ActorContext<String>, text: String| {
    leave_unhandled(context, &text);
    Behaviors::same()
  })
}

/// The kit keeps an unhandled message of the inner type as a kit does whose own behavior is transformed.
#[test]
fn an_unhandled_inner_message_stays_with_the_child_until_the_test_clears_it() {
  #[derive(Clone)]
  struct Lost(Arc<()>);

  let inner = Behaviors::setup(move |context: &mut dyn ActorContext<Lost>| {
    context.on_unhandled(Lost(Arc::new(())));
    Behaviors::empty()
  });
  let (mut kit, child) = parent_of(inner.transform_messages(|_: String| None));

  let context = kit.child_test_kit(&child).context_mut();
  assert!(context.unhandled_messages().is_empty(), "the message is no text");
  let [lost] = context.unhandled_messages_any().collect::<Vec<_>>()[..] else { panic!("the test sees one message") };
  let Lost(token) = lost.downcast_ref().expect("the message is the inner one");
  let token = Arc::downgrade(token);
  context.clear_unhandled();
  assert_eq!(context.unhandled_messages_any().count(), 0);
  assert!(token.upgrade().is_none(), "the kit has let go of the message");
}

/// Pekko has one list for the messages of both types (`StubbedActorContext.scala:98,269,274`).
#[test]
fn unhandled_messages_of_both_types_keep_their_order() {
  let mut kit = BehaviorTestKit::new(leaves_unhandled());
  for text in ["1", "2", "one", "3", "two", "three", "4"] {
    kit.run(text.to_owned());
  }
  assert_eq!(unhandled_of(&kit), ["Inner(1)", "Inner(2)", "one", "Inner(3)", "two", "three", "Inner(4)"]);
  assert_eq!(kit.context().unhandled_messages(), ["one", "two", "three"]);

  kit.context_mut().clear_unhandled();
  assert_eq!(unhandled_of(&kit), <[&str; 0]>::default());
  kit.run("5".to_owned());
  assert_eq!(unhandled_of(&kit), ["Inner(5)"]);
}

/// The kit learns the message type of a child as the test reads it, which must not sort the messages by type.
#[test]
fn unhandled_messages_of_a_child_keep_their_order_when_the_test_reads_it() {
  let child = Behaviors::setup(|context: &mut dyn ActorContext<String>| {
    ["1", "one", "2", "3", "two"].into_iter().for_each(|text| leave_unhandled(context, text));
    leaves_unhandled()
  });
  let (mut kit, child) = parent_of(child);
  let child_kit = kit.child_test_kit(&child);
  assert_eq!(unhandled_of(child_kit), ["Inner(1)", "one", "Inner(2)", "Inner(3)", "two"]);
  assert_eq!(child_kit.context().unhandled_messages(), ["one", "two"]);

  ["4", "three"].into_iter().for_each(|text| child_kit.run(text.to_owned()));
  assert_eq!(unhandled_of(child_kit), ["Inner(1)", "one", "Inner(2)", "Inner(3)", "two", "Inner(4)", "three"]);
}

#[test]
fn the_effects_of_an_inner_behavior_keep_their_order() {
  let target = TestInbox::<u32>::named("watched").actor_ref().clone();
  let (mut kit, child) = parent_of(transformed(move |context| {
    context.timer_scheduler().start_single_timer("k", Inner(1), SECOND).expect("the kit takes the timer");
    context.watch_with(&target, Inner(2));
    context.set_receive_timeout(SECOND, Inner(3));
    context.unwatch(&target);
  }));

  assert!(!kit.child_inbox(&child).has_messages());
  assert!(!kit.child_inbox_named::<String>("child").has_messages());
  let effects = kit.child_test_kit(&child).retrieve_all_effects();
  let in_order = matches!(
    &effects[..],
    [Effect::TimerScheduled(_), Effect::WatchedWithErased(_), Effect::ReceiveTimeoutSet(_), Effect::Unwatched(_)]
  );
  assert!(in_order, "{effects:?}");
}
