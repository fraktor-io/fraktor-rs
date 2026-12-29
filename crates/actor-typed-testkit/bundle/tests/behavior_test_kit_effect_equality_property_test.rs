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

//! Property tests of the equality that the behavior test kit's effect payloads
//! take from Pekko's `Effect` case classes (#1301).
//!
//! Each case draws two payloads from small domains, so equal and unequal pairs
//! both occur often, and compares `==` with a model of the case class: the
//! fields in Pekko's first parameter list are equal.

use std::{any::TypeId, convert::Infallible, time::Duration};

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_testkit_typed::behavior_test_kit::{
  effect::{AskInitiated, Scheduled, WatchedWithErased},
  TestInbox,
};

const CASES: usize = 512;

struct Rng(u64);

impl Rng {
  fn below(&mut self, bound: u64) -> u64 {
    self.0 ^= self.0 << 13;
    self.0 ^= self.0 >> 7;
    self.0 ^= self.0 << 17;
    self.0 % bound
  }

  fn millis(&mut self) -> Duration {
    Duration::from_millis(self.below(3))
  }
}

fn targets<T: Send + 'static>() -> [TestInbox<T>; 2] {
  [TestInbox::new(), TestInbox::new()]
}

#[test]
fn scheduled_is_equal_exactly_when_delay_target_and_message_are_equal() {
  let inboxes = targets::<u32>();
  let mut rng = Rng(0x5eed_0001);
  for _ in 0..CASES {
    let (left_delay, right_delay) = (rng.millis(), rng.millis());
    let (left_target, right_target) = (rng.below(2) as usize, rng.below(2) as usize);
    let (left_message, right_message) = (rng.below(3) as u32, rng.below(3) as u32);
    let left = Scheduled::expected(left_delay, inboxes[left_target].actor_ref(), left_message);
    let right = Scheduled::expected(right_delay, inboxes[right_target].actor_ref(), right_message);

    let model = left_delay == right_delay && left_target == right_target && left_message == right_message;
    assert_eq!(left == right, model, "Scheduled equality: {left_delay:?}/{left_target}/{left_message} vs {right_delay:?}/{right_target}/{right_message}");
    assert_eq!(left.delay(), left_delay);
    assert_eq!(left.message_ref::<u32>(), Some(&left_message));
    assert_eq!(left.message_ref::<u64>(), None);
    assert_eq!(left.target() == right.target(), left_target == right_target);
  }
}

#[test]
fn watched_with_is_equal_exactly_when_target_and_message_are_equal() {
  let inboxes = targets::<Infallible>();
  let mut rng = Rng(0x5eed_0002);
  for _ in 0..CASES {
    let (left_target, right_target) = (rng.below(2) as usize, rng.below(2) as usize);
    let (left_message, right_message) = (rng.below(3) as u32, rng.below(3) as u32);
    let left = WatchedWithErased::expected(inboxes[left_target].actor_ref(), left_message);
    let right = WatchedWithErased::expected(inboxes[right_target].actor_ref(), right_message);

    let model = left_target == right_target && left_message == right_message;
    assert_eq!(
      left == right,
      model,
      "WatchedWith equality: {left_target}/{left_message} vs {right_target}/{right_message}"
    );
    assert_eq!(left.with_message(|message: &u32| *message), Some(left_message));
    assert_eq!(left.with_message(|message: &u64| *message), None);
    assert_eq!(left.target() == right.target(), left_target == right_target);
  }
}

fn ask<Res: 'static>(target: &ActorRef<u32>, timeout: Duration) -> AskInitiated<u8> {
  AskInitiated::expected::<u32, Res>(target, timeout)
}

#[test]
fn ask_initiated_is_equal_exactly_when_target_timeout_and_response_type_are_equal() {
  let inboxes = targets::<u32>();
  let mut rng = Rng(0x5eed_0003);
  for _ in 0..CASES {
    let (left_target, right_target) = (rng.below(2) as usize, rng.below(2) as usize);
    let (left_timeout, right_timeout) = (rng.millis(), rng.millis());
    let (left_string, right_string) = (rng.below(2) == 0, rng.below(2) == 0);
    let make = |target: usize, timeout: Duration, string: bool| {
      if string {
        ask::<String>(inboxes[target].actor_ref(), timeout)
      } else {
        ask::<u64>(inboxes[target].actor_ref(), timeout)
      }
    };
    let left = make(left_target, left_timeout, left_string);
    let right = make(right_target, right_timeout, right_string);

    let model = left_target == right_target && left_timeout == right_timeout && left_string == right_string;
    assert_eq!(left == right, model, "AskInitiated equality: {left_target}/{left_timeout:?}/{left_string} vs {right_target}/{right_timeout:?}/{right_string}");
    assert_eq!(left.response_timeout(), left_timeout);
    let response_type = if left_string { TypeId::of::<String>() } else { TypeId::of::<u64>() };
    assert_eq!(left.response_type_id(), response_type);
    assert_eq!(left.target() == right.target(), left_target == right_target);
  }
}
