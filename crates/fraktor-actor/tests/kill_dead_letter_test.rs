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

// Regression tests for Issue #411: Pekko's `Kill` does not mix in
// `DeadLetterSuppression` (`Actor.scala:61`), so undeliverable `Kill`
// messages must publish as `DeadLetter` (and be logged by `DeadLetterListener`)
// rather than `SuppressedDeadLetter`.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::logging::{Info, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{AllDeadLetters, DeadLetter, DeadLetterSuppression, SuppressedDeadLetter},
  Kill, PoisonPill, Terminated,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestProbe;

#[derive(Clone, Debug, PartialEq, Eq)]
struct RegisteredSuppressed;

impl DeadLetterSuppression for RegisteredSuppressed {}

fn no_message_window() -> Duration {
  Duration::from_millis(100)
}

fn subscribe(spec: &FraktorSpec, probe: &TestProbe, class: EventClass) {
  spec.system().event_stream().subscribe(Some(probe.ref_handle()), class);
}

fn spawn_stopped_actor(spec: &mut FraktorSpec, sender: &ActorRef) -> ActorRef {
  let dead_actor = spec.system_mut().actor_of(echo_actor_props());
  spec.test_kit_mut().watch(&dead_actor);
  dead_actor.tell(PoisonPill, sender.clone());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &dead_actor);
  dead_actor
}

fn assert_kill_dead_letter(event: &DeadLetter, sender: &ActorRef, recipient: &ActorRef) {
  assert_eq!(event.message().downcast_ref::<Kill>(), Some(&Kill), "the message must be Kill");
  assert_eq!(event.sender(), sender, "the sender must match");
  assert_eq!(event.recipient(), recipient, "the recipient must match");
}

#[test]
fn kill_sent_to_stopped_actor_is_published_as_dead_letter_not_suppressed() {
  let mut spec = FraktorSpec::new("KillDeadLetterStoppedActor");
  let test_actor = spec.test_actor();
  let dead_actor = spawn_stopped_actor(&mut spec, &test_actor);

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());
  let mut all_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &all_listener, EventClass::of::<AllDeadLetters>());
  let mut info_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &info_listener, EventClass::of::<Info>());

  dead_actor.tell(Kill, test_actor.clone());

  let dead: DeadLetter = dead_listener.expect_msg_type();
  assert_kill_dead_letter(&dead, &test_actor, &dead_actor);
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  let all_dead: DeadLetter = all_listener.expect_msg_type();
  assert_kill_dead_letter(&all_dead, &test_actor, &dead_actor);
  all_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  let info: Info = info_listener.expect_msg_type();
  assert_eq!(info.level(), LogLevel::Info);
  assert_eq!(info.marker_name(), Some("pekkoDeadLetter"));
  assert_eq!(info.log_source(), dead_actor.path().to_string());
  info_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  spec.terminate();
}

#[test]
fn kill_sent_to_dead_letters_and_unresolved_selection_is_dead_letter() {
  let mut spec = FraktorSpec::new("KillDeadLetterDirectAndSelection");
  let test_actor = spec.test_actor();
  let dead_letters = spec.system().dead_letters();
  let dead_actor = spawn_stopped_actor(&mut spec, &test_actor);

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  dead_letters.tell(Kill, test_actor.clone());

  let direct: DeadLetter = dead_listener.expect_msg_type();
  assert_kill_dead_letter(&direct, &test_actor, &dead_letters);
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  let selection = spec.system().actor_selection(&dead_actor.path());
  selection.tell(Kill, test_actor.clone());

  let unresolved: DeadLetter = dead_listener.expect_msg_type();
  assert_eq!(unresolved.message().downcast_ref::<Kill>(), Some(&Kill), "the selection message must be Kill");
  assert_eq!(unresolved.sender(), &test_actor, "the selection sender must match");
  assert_eq!(unresolved.recipient().path(), dead_actor.path(), "the selection recipient path must match");
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  spec.terminate();
}

#[test]
fn poison_pill_and_registered_suppression_remain_suppressed() {
  let mut spec = FraktorSpec::new("KillDeadLetterSuppressionGuard");
  spec.system_mut().register_dead_letter_suppression::<RegisteredSuppressed>();
  let test_actor = spec.test_actor();
  let dead_letters = spec.system().dead_letters();
  let dead_actor = spawn_stopped_actor(&mut spec, &test_actor);

  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  dead_actor.tell(PoisonPill, test_actor.clone());
  dead_actor.tell(RegisteredSuppressed, test_actor.clone());

  let pill: SuppressedDeadLetter = suppressed_listener.expect_msg_type();
  assert_eq!(pill.message().downcast_ref::<PoisonPill>(), Some(&PoisonPill));
  assert_eq!(pill.sender(), &test_actor);
  assert_eq!(pill.recipient(), &dead_letters);

  let registered: SuppressedDeadLetter = suppressed_listener.expect_msg_type();
  assert_eq!(registered.message().downcast_ref::<RegisteredSuppressed>(), Some(&RegisteredSuppressed));
  assert_eq!(registered.sender(), &test_actor);
  assert_eq!(registered.recipient(), &dead_letters);

  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  spec.terminate();
}
