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

//! Port of Pekko v2.0.0
//! `actor-testkit-typed/.../testkit/typed/javadsl/TestProbeTest.java`.
//!
//! All eight cases are ported here.

use std::{
  panic::{self, AssertUnwindSafe},
  time::Duration,
};

use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, FishingOutcome, TestKitSettings};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct EventT {
  id: u64,
}

// TestProbeTest.java L32-44: testReceiveMessage
#[test]
fn test_receive_message() {
  let kit = ActorTestKit::new("TestProbeTestReceive");
  let probe = TestProbe::<EventT>::new(kit.system());

  for id in 1..=10 {
    let event = EventT { id };
    probe.actor_ref().tell(event);
    assert_eq!(probe.receive_message(), event);
  }

  probe.expect_no_message();
}

// TestProbeTest.java L47-59: testReceiveMessageMaxDuration
#[test]
fn test_receive_message_max_duration() {
  let kit = ActorTestKit::new("TestProbeTestReceiveMax");
  let probe = TestProbe::<EventT>::new(kit.system());

  for id in 1..=2 {
    let event = EventT { id };
    probe.actor_ref().tell(event);
    assert_eq!(probe.receive_message_within(Duration::from_millis(100)), event);
  }

  probe.expect_no_message();
}

// TestProbeTest.java L62-69: testReceiveMessageFailOnTimeout
#[test]
fn test_receive_message_fail_on_timeout() {
  let kit = ActorTestKit::new("TestProbeTestTimeout");
  let probe = TestProbe::<EventT>::new(kit.system());

  let result = panic::catch_unwind(AssertUnwindSafe(|| {
    let _ = probe.receive_message_within(Duration::from_millis(100));
  }));
  assert!(result.is_err(), "receive_message_within must panic on timeout");
}

// TestProbeTest.java L72-94: testAwaitAssert
#[test]
fn test_await_assert() {
  let kit = ActorTestKit::new("TestProbeTestAwaitAssert");
  let probe = TestProbe::<&'static str>::new(kit.system());

  probe.await_assert_default(|| ());
  probe.await_assert_within(Duration::from_secs(3), || ());
  let await_assert_result =
    probe.await_assert(Duration::from_secs(3), kit.test_kit_settings().dilated(Duration::from_millis(100)), || {
      "some result"
    });

  assert_eq!(await_assert_result, "some result");
}

// TestProbeTest.java L97-107: testAwaitAssertThrowingCheckedException
//
// Rust has no checked exceptions; the failure the assertion raises is a panic,
// and it reaches the caller once the default timeout has passed.
#[test]
#[should_panic(expected = "checked exception")]
fn test_await_assert_throwing_checked_exception() {
  let kit = ActorTestKit::new("TestProbeTestAwaitAssertFail");
  let settings = TestKitSettings::with_time_factor(kit.test_kit_settings().time_factor() * 0.05);
  let probe = TestProbe::<&'static str>::with_settings(kit.system(), "testProbe", settings);

  probe.await_assert_default::<()>(|| panic!("checked exception"));
}

// TestProbeTest.java L110-117: testExpectMessage
#[test]
fn test_expect_message() {
  let kit = ActorTestKit::new("TestProbeTestExpect");
  let probe = TestProbe::<&'static str>::new(kit.system());

  probe.actor_ref().tell("message");
  let message_result = probe.expect_message("message");
  assert_eq!(message_result, "message");

  probe.actor_ref().tell("message2");
  let expect_class_result = probe.receive_message();
  assert_eq!(expect_class_result, "message2");

  probe.expect_no_message();
}

// TestProbeTest.java L120-135: testFish
#[test]
fn test_fish() {
  let kit = ActorTestKit::new("TestProbeTestFish");
  let probe = TestProbe::<&'static str>::new(kit.system());
  probe.actor_ref().tell("one");
  probe.actor_ref().tell("one");
  probe.actor_ref().tell("two");

  let results = probe.fish_for_message(Duration::from_secs(3), "hint", |message| match *message {
    | "one" => FishingOutcome::ContinueAndIgnore,
    | "two" => FishingOutcome::Complete,
    | _ => FishingOutcome::Fail(String::from("error")),
  });

  assert_eq!(results, vec!["two"]);
}

// TestProbeTest.java L138-148: testWithin
#[test]
fn test_within() {
  let kit = ActorTestKit::new("TestProbeTestWithin");
  let probe = TestProbe::<&'static str>::new(kit.system());

  let within_result = probe.within_max(Duration::from_secs(3), || "result");

  assert_eq!(within_result, "result");
}
