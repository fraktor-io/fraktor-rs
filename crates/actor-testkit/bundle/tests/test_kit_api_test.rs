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

//! Ported from Apache Pekko v2.0.0,
//! `testkit/src/test/java/org/apache/pekko/testkit/javadsl/TestKitApiTest.java`.
//!
//! Upstream only compiles `compileOnlyTestCase` (26-181) and calls every method of the Java `TestKit` on `null`.
//! The port makes the same calls on a real system. The Java `TestKit` wraps a `TestProbe`
//! (`testkit/src/main/scala/org/apache/pekko/testkit/javadsl/TestKit.scala:54`), so the calls go to a [`TestProbe`],
//! and to the test kit of the [`FraktorSpec`] for the methods that the port keeps there. Rust has no overloads: a
//! Java overload that leaves an argument out passes its default here.

use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, PoisonPill, Props,
  },
  message::Message,
};
use fraktor_testkit::{
  fraktorspec::FraktorSpec,
  test_actors::echo_actor_props,
  test_kit::{expected_messages::ClassOf, AutoPilot, AutoPilotControl, ReceiveWhile, TestProbe},
  test_kit_extension::TestKitSettings,
};

const MAX: Duration = Duration::from_secs(3);
const INTERVAL: Duration = Duration::from_millis(200);

/// Stands for `Props.empty()`, whose actor handles no message.
struct EmptyActor;

impl Actor for EmptyActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn empty_props() -> Props {
  Props::new(|| EmptyActor)
}

struct Reply(&'static str);

impl AutoPilot for Reply {
  fn run(&mut self, sender: &ActorRef, _message: Message) -> AutoPilotControl {
    sender.tell(self.0, sender.no_sender());
    AutoPilotControl::NoAutoPilot
  }
}

fn text(message: &Message) -> Option<&'static str> {
  message.downcast_ref::<&'static str>().copied()
}

fn texts(messages: &[Message]) -> Vec<&'static str> {
  messages.iter().filter_map(text).collect()
}

/// Has the test actor of `probe` receive `messages` from `sender`.
fn tell_all(probe: &TestProbe, sender: &ActorRef, messages: &[&'static str]) {
  for message in messages {
    probe.ref_handle().tell(*message, sender.clone());
  }
}

/// `awaitAssert` and `awaitCond` (TestKitApiTest.java:32-69).
fn await_calls(spec: &mut FraktorSpec, probe: &mut TestProbe) {
  let default_max = spec.test_kit_settings().single_expect_default_timeout();
  for (max, interval) in [(default_max, Duration::from_millis(100)), (MAX, INTERVAL)] {
    assert_eq!(spec.await_assert(max, interval, || "asserted"), "asserted");
  }

  probe.await_cond(|| true, default_max);
  probe.await_cond(|| true, MAX);
  let mut polls = 0;
  probe.await_cond_every(
    || {
      polls += 1;
      polls == 2
    },
    MAX,
    INTERVAL,
    "details",
  );
  assert_eq!(polls, 2);
}

/// `childActorOf` (TestKitApiTest.java:71-74).
fn child_calls(spec: &mut FraktorSpec, probe: &mut TestProbe) {
  let parent = probe.ref_handle().path().to_string();
  let unnamed = probe.child_actor_of(empty_props());
  let named = probe.child_actor_of_named(empty_props(), "name");
  let supervised = probe.child_actor_of_with_supervisor(empty_props(), SupervisorStrategy::default_strategy());
  assert_eq!(named.path().to_string(), format!("{parent}/name"));
  for child in [unnamed, supervised] {
    assert!(child.path().to_string().starts_with(&format!("{parent}/")), "{child:?}");
  }

  let kit = spec.test_kit_mut();
  let child = kit.child_actor_of(empty_props(), Some("name"), SupervisorStrategy::default_strategy());
  assert_eq!(child.path().to_string(), format!("{}/name", kit.test_actor().path()));
}

/// `expectMsg`, `expectMsgClass`, `expectMsgEquals` and `expectMsgPF` (TestKitApiTest.java:78-100).
fn expect_one_calls(probe: &mut TestProbe, sender: &ActorRef) {
  tell_all(probe, sender, &["message"; 7]);
  assert_eq!(probe.expect_msg("message"), *"message");
  assert_eq!(probe.expect_msg_within(MAX, "message"), *"message");
  assert_eq!(probe.expect_msg_hint(MAX, "hint", "message"), *"message");
  assert_eq!(probe.expect_msg_type::<&'static str>(), "message");
  assert_eq!(probe.expect_msg_type_within::<&'static str>(MAX), "message");
  assert_eq!(probe.expect_msg_pf(MAX, "hint", text), "message");
  assert_eq!(probe.expect_msg_pf(MAX, "hint", |_| Some(())), ());
}

/// `expectNoMessage` and `expectTerminated` (TestKitApiTest.java:102-106).
fn silence_and_termination_calls(probe: &mut TestProbe, settings: TestKitSettings) {
  probe.expect_no_message_default();
  probe.expect_no_message(settings.dilated(INTERVAL));

  for max in [settings.single_expect_default_timeout(), MAX] {
    let target = probe.child_actor_of(empty_props());
    probe.watch(&target);
    target.tell(PoisonPill, target.no_sender());
    assert_eq!(probe.expect_terminated(&target, max).target(), &target);
  }
}

/// `fishForMessage` and `fishForSpecificMessage` (TestKitApiTest.java:110-125).
fn fishing_calls(probe: &mut TestProbe, sender: &ActorRef) {
  tell_all(probe, sender, &["other", "fishResult1", "other", "fishResult2"]);
  let found = probe.fish_for_message_hint(MAX, "hint", |message| Some(message == *"fishResult1"));
  assert_eq!(found, *"fishResult1");
  let found = probe.fish_for_specific_message_hint(MAX, "hint", |message| {
    text(message).filter(|message| *message == "fishResult2").map(str::len)
  });
  assert_eq!(found, "fishResult2".len());
}

/// `receiveN`, `receiveOne` and `receiveWhile` (TestKitApiTest.java:127-148).
fn receive_calls(probe: &mut TestProbe, sender: &ActorRef, default_max: Duration) {
  tell_all(probe, sender, &["message"; 21]);
  assert_eq!(probe.receive_n(10, default_max).len(), 10);
  assert_eq!(probe.receive_n(10, MAX).len(), 10);
  let one = probe.receive_one(MAX).expect("the last message is queued");
  assert_eq!(one.message(), "message");
  assert!(probe.receive_one(Duration::ZERO).is_none());

  tell_all(probe, sender, &["one", "two"]);
  assert_eq!(probe.receive_while(ReceiveWhile::new().max(MAX).messages(1), text), ["one"]);
  let limits = ReceiveWhile::new().max(MAX).idle(Duration::from_millis(50)).messages(10);
  assert_eq!(probe.receive_while(limits, |_| Some("result")), ["result"]);
}

/// `ignoreMsg` and `ignoreNoMsg` (TestKitApiTest.java:152-156).
fn ignoring_calls(probe: &mut TestProbe, sender: &ActorRef) {
  probe.ignore_msg(|message| *message == *"ignored");
  tell_all(probe, sender, &["ignored", "kept"]);
  probe.expect_msg("kept");
  probe.ignore_no_msg();
  tell_all(probe, sender, &["ignored"]);
  probe.expect_msg("ignored");
}

/// `expectMsgAllOf`, `expectMsgAnyOf` and `expectMsgAnyClassOf`, each with and without a time
/// (TestKitApiTest.java:158-163).
fn expect_several_calls(probe: &mut TestProbe, sender: &ActorRef) {
  tell_all(probe, sender, &["two", "one", "one", "two", "two", "one"]);
  assert_eq!(texts(&probe.expect_msg_all_of(&["one", "two"])), ["two", "one"]);
  assert_eq!(texts(&probe.expect_msg_all_of_within(MAX, &["one", "two"])), ["one", "two"]);
  assert_eq!(probe.expect_msg_any_of(&["one", "two"]), *"two");
  assert_eq!(probe.expect_msg_any_of_within(MAX, &["one", "two"]), *"one");

  for number in [1_i32, 2] {
    probe.ref_handle().tell(number, sender.clone());
  }
  assert_eq!(probe.expect_msg_any_class_of(&[ClassOf::of::<i32>()]), 1);
  assert_eq!(probe.expect_msg_any_class_of_within(MAX, &[ClassOf::of::<i32>()]), 2);
}

/// `getLastSender`, `getSystem`, `getRemaining`, `getRemainingOrDefault`, `dilated`, `getTestActor` and `msgAvailable`
/// (TestKitApiTest.java:76, 165-171).
fn query_calls(spec: &mut FraktorSpec, probe: &mut TestProbe, sender: &ActorRef) {
  assert!(!probe.msg_available());
  tell_all(probe, sender, &["message"]);
  assert!(probe.msg_available());
  probe.expect_msg("message");
  assert!(!probe.msg_available());
  assert_eq!(probe.last_message().sender(), sender);

  assert_eq!(spec.system().name(), "TestKitApiTest");
  assert_eq!(spec.test_actor(), spec.test_kit_mut().test_actor());
  let settings = spec.test_kit_settings();
  assert_eq!(settings.dilated(MAX).as_secs_f64(), MAX.as_secs_f64() * settings.test_time_factor());

  let default = settings.dilated(settings.single_expect_default_timeout());
  assert_eq!(spec.test_kit_mut().remaining_or_default(), default);
  let short = default / 2;
  spec.within(settings.single_expect_default_timeout() / 2, |spec| {
    assert!(spec.remaining() <= short);
    assert!(spec.test_kit_mut().remaining_or_default() <= short);
  });
}

/// `forward`, `send`, `watch`, `unwatch` and `setAutoPilot` (TestKitApiTest.java:173-178).
fn message_calls(spec: &mut FraktorSpec, probe: &mut TestProbe, sender: &ActorRef) {
  let echo = probe.child_actor_of(echo_actor_props());
  probe.send(&echo, "message");
  probe.expect_msg("message");
  assert_eq!(probe.last_message().sender(), &echo);

  tell_all(probe, sender, &["forwarded"]);
  probe.expect_msg("forwarded");
  let mut receiver = TestProbe::new(spec.system_mut());
  probe.forward(&receiver.ref_handle());
  receiver.expect_msg("forwarded");
  assert_eq!(receiver.last_message().sender(), sender);

  probe.watch(&echo);
  probe.unwatch(&echo);
  echo.tell(PoisonPill, echo.no_sender());
  probe.expect_no_message(spec.test_kit_settings().dilated(Duration::from_millis(100)));

  probe.set_auto_pilot(Reply("piloted"));
  receiver.send(&probe.ref_handle(), "message");
  receiver.expect_msg("piloted");
  probe.expect_msg("message");
}

// `compileOnlyTestCase` (TestKitApiTest.java:26-181).
#[test]
fn every_method_of_the_java_test_kit_is_usable() {
  let mut spec = FraktorSpec::new("TestKitApiTest");
  let settings = spec.test_kit_settings();
  let mut probe = TestProbe::new(spec.system_mut());
  let sender = TestProbe::new(spec.system_mut()).ref_handle();

  await_calls(&mut spec, &mut probe);
  child_calls(&mut spec, &mut probe);
  expect_one_calls(&mut probe, &sender);
  silence_and_termination_calls(&mut probe, settings);
  fishing_calls(&mut probe, &sender);
  receive_calls(&mut probe, &sender, settings.single_expect_default_timeout());
  ignoring_calls(&mut probe, &sender);
  expect_several_calls(&mut probe, &sender);
  query_calls(&mut spec, &mut probe, &sender);
  message_calls(&mut spec, &mut probe, &sender);

  // `TestKit.shutdownActorSystem` (TestKitApiTest.java:180).
  spec.terminate();
  assert!(spec.system().is_terminated());
}
