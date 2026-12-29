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

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TransformMessagesSpec.scala.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, MessageTransformer},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

fn int_to_string(probe: ActorRef<String>) -> Behavior<i32> {
  Behaviors::receive_message(move |message: String| {
    probe.tell(message);
    Behaviors::same()
  })
  .transform_messages(|n: i32| (n != 13).then(|| n.to_string()))
}

#[test]
fn transform_messages_should_transform_from_an_outer_type_to_an_inner_type() {
  let mut kit = ActorTestKit::new("TransformMessagesOuterToInner");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(int_to_string(probe.actor_ref().clone()));

  actor.tell(42);
  probe.expect_message(String::from("42"));
  kit.shutdown_test_kit();
}

#[test]
fn transform_messages_should_filter_messages() {
  let mut kit = ActorTestKit::new("TransformMessagesFilter");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(int_to_string(probe.actor_ref().clone()));

  actor.tell(42);
  actor.tell(13);
  actor.tell(43);
  probe.expect_message(String::from("42"));
  probe.expect_message(String::from("43"));
  kit.shutdown_test_kit();
}

#[test]
fn transform_messages_should_not_build_up_when_the_same_transform_messages_is_used_many_times_initially() {
  let mut kit = ActorTestKit::new("TransformMessagesSameInitially");
  let probe = kit.create_test_probe::<String>();
  let transform_count = Arc::new(AtomicUsize::new(0));

  let counter = Arc::clone(&transform_count);
  let transform_pf = MessageTransformer::new(move |s: String| {
    counter.fetch_add(1, Ordering::SeqCst);
    Some(s)
  });

  let probe_ref = probe.actor_ref().clone();
  let inner = Behaviors::receive_message(move |message: String| {
    probe_ref.tell(message);
    Behaviors::same()
  });
  let behavior = inner.transform_messages(&transform_pf).transform_messages(&transform_pf);
  let actor = kit.spawn(behavior);

  actor.tell(String::from("42"));
  probe.expect_message(String::from("42"));
  assert_eq!(transform_count.load(Ordering::SeqCst), 1);
  kit.shutdown_test_kit();
}

#[test]
fn transform_messages_should_not_build_up_when_the_same_transform_messages_is_used_many_times_recursively() {
  let mut kit = ActorTestKit::new("TransformMessagesSameRecursively");
  let probe = kit.create_test_probe::<String>();
  let transform_count = Arc::new(AtomicUsize::new(0));

  let counter = Arc::clone(&transform_count);
  let transform_pf = MessageTransformer::new(move |s: String| {
    counter.fetch_add(1, Ordering::SeqCst);
    Some(s)
  });

  fn next(probe_ref: ActorRef<String>, pf: MessageTransformer<String, String>) -> Behavior<String> {
    let pf_for_next = pf.clone();
    let probe_for_next = probe_ref;
    Behaviors::receive_message(move |message: String| {
      probe_for_next.tell(message);
      next(probe_for_next.clone(), pf_for_next.clone())
    })
    .transform_messages(pf)
  }

  let actor = kit.spawn(next(probe.actor_ref().clone(), transform_pf));

  actor.tell(String::from("42"));
  probe.expect_message(String::from("42"));
  assert_eq!(transform_count.load(Ordering::SeqCst), 1);

  actor.tell(String::from("43"));
  probe.expect_message(String::from("43"));
  assert_eq!(transform_count.load(Ordering::SeqCst), 2);
  kit.shutdown_test_kit();
}

#[test]
fn transform_messages_should_not_allow_mixing_different_transform_messages_in_the_same_behavior_stack() {
  let mut kit = ActorTestKit::new("TransformMessagesMixingDisallowed");
  let probe = kit.create_test_probe::<String>();

  fn transform(behavior: Behavior<String>) -> Behavior<String> {
    behavior.transform_messages(|s: String| Some(s.to_lowercase()))
  }

  LoggingTestKit::error("transformMessages can only be used one time").expect(kit.system(), || {
    let actor = kit.spawn(transform(transform(Behaviors::receive_message(|_: String| Behaviors::same()))));
    probe.expect_terminated_within(&actor, Duration::from_secs(3));
  });
  kit.shutdown_test_kit();
}

#[test]
fn transform_messages_should_be_possible_to_combine_with_inner_timers() {
  let mut kit = ActorTestKit::new("TransformMessagesInnerTimers");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();

  let behavior = Behaviors::with_timers(move |timers| {
    timers
      .start_single_timer("a", String::from("a"), Duration::from_millis(10))
      .expect("the scheduler takes the timer");
    let probe_ref = probe_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      probe_ref.tell(msg);
      Behaviors::same()
    })
  })
  .transform_messages(|msg: String| Some(msg.to_uppercase()));

  let actor = kit.spawn(behavior);

  probe.expect_message(String::from("A"));

  actor.tell(String::from("b"));
  probe.expect_message(String::from("B"));
  kit.shutdown_test_kit();
}

#[test]
fn transform_messages_should_be_possible_to_combine_with_outer_timers() {
  let mut kit = ActorTestKit::new("TransformMessagesOuterTimers");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();

  let behavior = Behaviors::with_timers(move |timers| {
    timers
      .start_single_timer("a", String::from("a"), Duration::from_millis(10))
      .expect("the scheduler takes the timer");
    let probe_ref = probe_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      probe_ref.tell(msg);
      Behaviors::same()
    })
    .transform_messages(|msg: String| Some(msg.to_uppercase()))
  });

  let actor = kit.spawn(behavior);

  probe.expect_message(String::from("A"));

  actor.tell(String::from("b"));
  probe.expect_message(String::from("B"));
  kit.shutdown_test_kit();
}
