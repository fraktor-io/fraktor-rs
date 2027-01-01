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

//! Each call fails in a child process of this binary, which has to end as a failed test does: with the
//! message of the call and the exit code 101. `child_test_kit` returns there, and its test passes. Pekko throws an error, and leaves the values to the garbage
//! collector (`TestInboxImpl.scala:45-51,88-114`, `TestProbeImpl.scala:172-183,219-225,265-332`,
//! `TestKit.scala:828-836`, `StubbedActorContext.scala:175-189,205-209`, `BehaviorTestKitImpl.scala:219-230`, `Effect.scala:55-92,220`,
//! `TestActorRef.scala:105-117`).

use super::{
  failing_test::{Case, TEST_FAILED, TEST_PASSED},
  scene::Call,
};

/// Runs a test that makes `call` while `waiting` values wait. The call takes `taken` of them, and holds
/// `brought` values beside. It has to drop these, and the test all of them.
fn fails_with_its_message(call: Call, waiting: usize, taken: usize, brought: usize) {
  let report = Case { call, waiting }.run().expect("the test binary runs again");
  assert_eq!(report.status.code(), Some(TEST_FAILED), "{call:?} ended with {}:\n{}", report.status, report.errors);
  let message = call.message(waiting).expect("the call fails");
  assert!(report.errors.contains(message), "{call:?} prints no `{message}`:\n{}", report.errors);
  assert!(report.shows(message), "{call:?} fails with {:?}", report.failure);
  assert_eq!(report.dropped_by_the_call, Some(taken + brought), "{call:?} drops what it holds");
  assert_eq!(report.dropped_by_the_test, Some(waiting + brought), "the owner drops what {call:?} did not take");
}

/// Runs a test whose `call` returns while one value waits, and while two do. It has to drop none of them, and
/// the test all.
fn returns(call: Call) {
  for waiting in 1..=2 {
    let report = Case { call, waiting }.run().expect("the test binary runs again");
    assert_eq!(report.failure, None, "{call:?} returns");
    assert_eq!(report.status.code(), Some(TEST_PASSED), "{call:?} ended with {}:\n{}", report.status, report.errors);
    assert_eq!(report.dropped_by_the_call, Some(0), "{call:?} leaves the values to the child");
    assert_eq!(report.dropped_by_the_test, Some(waiting), "the values go with the child");
  }
}

#[test]
fn an_ask_is_answered_twice() {
  fails_with_its_message(Call::AskIsOver, 0, 0, 1);
}

#[test]
fn an_ask_is_given_an_answer_of_another_type() {
  fails_with_its_message(Call::AnswerHasOtherType, 0, 0, 1);
}

#[test]
fn an_ask_maps_its_answer_to_another_type() {
  fails_with_its_message(Call::AnswerMapsToOtherType, 0, 0, 1);
}

#[test]
fn a_message_adapter_is_given_another_type() {
  fails_with_its_message(Call::InputHasOtherType, 0, 0, 1);
}

#[test]
fn a_message_adapter_makes_another_type() {
  fails_with_its_message(Call::InputMapsToOtherType, 0, 0, 1);
}

#[test]
fn a_reference_of_an_adapter_is_told_another_type() {
  fails_with_its_message(Call::AdapterRefusesOther, 1, 1, 0);
  fails_with_its_message(Call::AdapterRefusesOther, 2, 1, 0);
}

#[test]
fn a_reference_of_a_spawned_adapter_is_told_another_type() {
  fails_with_its_message(Call::SpawnedAdapterRefusesOther, 0, 0, 1);
}

#[test]
fn a_child_watches_with_messages_of_another_type() {
  returns(Call::ChildKeepsOtherType);
}

#[test]
fn a_child_sets_receive_timeouts_with_messages_of_another_type() {
  returns(Call::ChildKeepsOtherTimeout);
}

#[test]
fn a_child_starts_timers_with_messages_of_another_type() {
  returns(Call::ChildKeepsOtherTimer);
}

#[test]
fn a_child_leaves_messages_of_another_type_unhandled() {
  returns(Call::ChildKeepsOtherUnhandled);
}

#[test]
fn a_stopped_test_actor_receives() {
  fails_with_its_message(Call::ActorHasStopped, 0, 0, 1);
}

#[test]
fn a_test_actor_receives_while_it_runs() {
  fails_with_its_message(Call::ActorIsBusy, 0, 0, 1);
}

#[test]
fn a_test_actor_receives_after_the_end_of_its_system() {
  fails_with_its_message(Call::SystemIsGone, 0, 0, 1);
}

#[test]
fn a_test_actor_returns_an_error_that_owns_a_value() {
  fails_with_its_message(Call::ActorFails, 0, 0, 1);
}

/// `test_kit_queue_drop` catches the failures of these calls. Here they leave the test.
#[test]
fn the_calls_of_inboxes_and_probes_fail() {
  fails_with_its_message(Call::InboxFindsOther, 2, 1, 1);
  fails_with_its_message(Call::ReplyIsOther, 1, 1, 1);
  fails_with_its_message(Call::ReplyIsUnexpected, 1, 1, 0);
  fails_with_its_message(Call::ProbeFindsOther, 1, 1, 1);
  fails_with_its_message(Call::ProbeFindsMessage, 1, 1, 0);
  fails_with_its_message(Call::FisherFails, 2, 2, 1);
  fails_with_its_message(Call::FisherMatchesNothing, 2, 2, 1);
  fails_with_its_message(Call::FishingTimesOut, 2, 2, 0);
  fails_with_its_message(Call::ProbeReceivesTooFew, 2, 2, 0);
  fails_with_its_message(Call::ClassicProbeReceivesTooFew, 2, 2, 0);
}
