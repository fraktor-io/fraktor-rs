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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/serialization/SystemMessageSerializationSpec.scala`.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    error::ActorInitializationError,
    supervision::{ActorError, Directive, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  dispatch::{Failure, RestartCause, SystemMessage},
  message::Message,
  serialization::SerializationErrorKind,
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::{SystemMessageSerializer, ThrowableNotSerializableException},
};

use crate::{
  assert_replaced, start_system_with,
  support::{failure_setup, BoundError, UnboundError},
  Fixture, TestError,
};

const NAME: &str = SystemMessageSerializer::NAME;

fn round_trip(fixture: &Fixture, message: SystemMessage) -> SystemMessage {
  let read = fixture.round_trip(NAME, &Message::new(message));
  read.downcast_ref::<SystemMessage>().expect("a system message").clone()
}

fn assert_cause(cause: &RestartCause, text: &str) {
  let known = cause.with_ref(|cause: &ThrowableNotSerializableException| assert_replaced(cause, text));
  assert_eq!(known, Ok(Some(())));
}

/// Lines 47-73.
#[test]
fn serialize_and_deserialize_each_system_message() {
  let mut fixture = Fixture::new();
  let (first, second) = (fixture.actor(), fixture.actor());

  assert!(matches!(
    round_trip(&fixture, SystemMessage::Create { failure: None }),
    SystemMessage::Create { failure: None }
  ));
  assert!(matches!(round_trip(&fixture, SystemMessage::Suspend), SystemMessage::Suspend));
  assert!(matches!(round_trip(&fixture, SystemMessage::Terminate), SystemMessage::Terminate));
  let cause = RestartCause::new(ActorError::custom(TestError("test2")));
  let SystemMessage::Recreate { cause } = round_trip(&fixture, SystemMessage::Recreate { cause }) else {
    panic!("not a Recreate")
  };
  assert_cause(&cause, "test2");
  let cause = Some(RestartCause::new(ActorError::custom(TestError("test3"))));
  let SystemMessage::Resume { cause: Some(cause) } = round_trip(&fixture, SystemMessage::Resume { cause }) else {
    panic!("not a Resume with a cause")
  };
  assert_cause(&cause, "test3");
  let resumed = round_trip(&fixture, SystemMessage::Resume { cause: None });
  assert!(matches!(resumed, SystemMessage::Resume { cause: None }), "{resumed:?}");

  for asynchronous in [true, false] {
    let message = SystemMessage::Supervise { child: first.clone(), is_async: asynchronous };
    let SystemMessage::Supervise { child, is_async } = round_trip(&fixture, message) else { panic!("not a Supervise") };
    assert_eq!((child, is_async), (first.clone(), asynchronous));
  }
  let watch = SystemMessage::Watch { watchee: first.clone(), watcher: second.clone() };
  let SystemMessage::Watch { watchee, watcher } = round_trip(&fixture, watch) else { panic!("not a Watch") };
  assert_eq!((&watchee, &watcher), (&first, &second));
  let unwatch = SystemMessage::Unwatch { watchee, watcher };
  let SystemMessage::Unwatch { watchee, watcher } = round_trip(&fixture, unwatch) else { panic!("not an Unwatch") };
  assert_eq!((&watchee, &watcher), (&first, &second));
  for (existence_confirmed, address_terminated) in [(true, true), (true, false), (false, true)] {
    let sent = SystemMessage::DeathWatchNotification { actor: first.clone(), existence_confirmed, address_terminated };
    let SystemMessage::DeathWatchNotification { actor, existence_confirmed: confirmed, address_terminated: gone } =
      round_trip(&fixture, sent)
    else {
      panic!("not a DeathWatchNotification")
    };
    assert_eq!((actor, confirmed, gone), (first.clone(), existence_confirmed, address_terminated));
  }
}

/// Lines 60-63.
#[test]
fn resolve_serializer_for_each_system_message() {
  let mut fixture = Fixture::new();
  let child = fixture.actor();
  for message in [
    SystemMessage::Create { failure: None },
    SystemMessage::Terminate,
    SystemMessage::Supervise { child, is_async: true },
  ] {
    let bound = fixture.serialization.find_serializer_for(&Message::new(message)).expect("a bound serializer");
    assert_eq!(bound.class_name(), NAME);
  }
}

fn round_trip_failure(fixture: &mut Fixture, cause: ActorError, uid: i32) -> Box<Failure> {
  let child = fixture.actor();
  let failure = Box::new(Failure::new(child.clone(), cause));
  let SystemMessage::Failed { failure, uid: read } = round_trip(fixture, SystemMessage::Failed { failure, uid }) else {
    panic!("not a Failed")
  };
  assert_eq!((failure.child(), read), (&child, uid));
  failure
}

fn round_trip_create(cause: ActorError) -> ActorError {
  let mut fixture = Fixture::of(start_system_with(failure_setup()));
  let sent = ActorInitializationError::from_parts(Some(fixture.actor()), String::from("test"), Some(cause));
  let SystemMessage::Create { failure: Some(read) } =
    round_trip(&fixture, SystemMessage::Create { failure: Some(sent.clone()) })
  else {
    panic!("not a Create with a failure")
  };
  assert_eq!((read.to_string(), read.actor()), (sent.to_string(), sent.actor()));
  read.cause().expect("a cause").clone()
}

/// Lines 76-86.
#[test]
fn serialize_and_deserialize_create_with_a_failure() {
  let cause = round_trip_create(BoundError::new(String::from("test5")).into());
  assert_eq!(cause.downcast_ref::<BoundError>().expect("the type is kept").to_string(), "test5");
}

/// Lines 88-98.
#[test]
fn serialize_and_deserialize_create_with_a_failure_that_is_not_serializable() {
  let cause = round_trip_create(UnboundError::new(String::from("test6")).into());
  let cause = cause.downcast_ref::<ThrowableNotSerializableException>().expect("the replacement");
  assert_eq!((cause.original_message(), cause.original_class_name()), ("test6", UnboundError::NAME));
}

/// Lines 100-110, with an exception that has a serializer here.
#[test]
fn serialize_and_deserialize_failed() {
  let exception = ActorInitializationError::new(String::from("test7"));
  let failure = round_trip_failure(&mut Fixture::new(), ActorError::custom(exception.clone()), -1);
  let text = failure.with_cause_ref(|cause: &ActorInitializationError| cause.to_string());
  assert_eq!(text, Ok(Some(exception.to_string())));
}

/// Lines 112-122.
#[test]
fn serialize_and_deserialize_failed_when_the_exception_is_not_serializable() {
  let failure = round_trip_failure(&mut Fixture::new(), ActorError::custom(TestError("test8")), 1234);
  let known = failure.with_cause_ref(|cause: &ThrowableNotSerializableException| assert_replaced(cause, "test8"));
  assert_eq!(known, Ok(Some(())));
}

/// Fails to start.
struct FailingChild;

impl Actor for FailingChild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    Err(BoundError::new(String::from("test9")).into())
  }
}

/// Escalates the failure of its [`FailingChild`], so that its restart shows the `Failed` it was told.
struct EscalatingParent {
  told: Arc<Mutex<Vec<Failure>>>,
}

impl Actor for EscalatingParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context
      .actor_of(Props::new(|| FailingChild), "child")
      .map(drop)
      .map_err(|error| ActorError::message(error.to_string()))
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(1).with_decider(|_: &ActorRef, _: &FailureCause| Directive::Escalate)
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let failure = message.and_then(|message| message.downcast_ref::<Failure>());
    self.told.lock().expect("no panic").extend(failure.cloned());
    Ok(())
  }
}

struct Grandparent {
  told: Arc<Mutex<Vec<Failure>>>,
}

impl Actor for Grandparent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let told = Arc::clone(&self.told);
    let parent = context
      .actor_of(Props::new(move || EscalatingParent { told: Arc::clone(&told) }), "parent")
      .map_err(|error| ActorError::message(error.to_string()))?;
    parent.tell("start", parent.no_sender());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(1).with_decider(|_: &ActorRef, _: &FailureCause| Directive::Restart)
  }
}

/// `ActorCell.scala:694-699`: the `Failed` of an actor that cannot start crosses the wire with the
/// `ActorInitializationException` of the actor around what the actor threw.
#[test]
fn serialize_and_deserialize_failed_of_an_actor_that_cannot_start() {
  let mut fixture = Fixture::of(start_system_with(failure_setup()));
  let told = Arc::new(Mutex::new(Vec::new()));
  let sent = Arc::clone(&told);
  let top = fixture.system.actor_of(Props::new(move || Grandparent { told: Arc::clone(&sent) }));
  top.tell("start", top.no_sender());
  fixture.system.run_until_idle();
  let told = told.lock().expect("no panic").clone();
  let [failure] = told.as_slice() else { panic!("the parent is told of one failure: {told:?}") };
  let child = failure.child().clone();

  let message = SystemMessage::Failed { failure: Box::new(failure.clone()), uid: child.uid() };
  let SystemMessage::Failed { failure: read, uid } = round_trip(&fixture, message) else { panic!("not a Failed") };

  // The child is gone by now, so its reference is resolved to one of the same path.
  assert_eq!((read.child().path(), uid), (child.path(), child.uid()));
  let error = read.with_cause_ref(ActorInitializationError::clone).expect("nobody else reads it");
  let error = error.expect("an initialization error");
  let text = format!("{}: exception during creation, root cause message: [test9]", child.path());
  assert_eq!((error.to_string(), error.actor().map(ActorRef::path)), (text.clone(), Some(child.path())));
  assert_eq!((read.message(), read.cause_name()), (Some(text.as_str()), "ActorInitializationException"));
  let cause = error.cause().expect("the cause").downcast_ref::<BoundError>().map(ToString::to_string);
  assert_eq!(cause.as_deref(), Some("test9"));
}

/// `SystemMessageFormats.proto`: a message with one number and no data has these two bytes.
#[test]
fn the_type_numbers_are_those_of_the_wire_format() {
  let fixture = Fixture::new();
  for (message, number) in
    [(SystemMessage::Create { failure: None }, 0), (SystemMessage::Suspend, 2), (SystemMessage::Terminate, 4)]
  {
    let written = fixture.serialize(NAME, &Message::new(message));
    assert_eq!((written.message(), written.manifest()), ([0x08, number].as_slice(), ""));
    assert_eq!(written.serializer_id().value(), 22);
  }
}

#[test]
fn malformed_system_messages_are_refused() {
  let fixture = Fixture::new();
  let read = |bytes: &[u8]| {
    let error = fixture.serialization.deserialize(bytes, SystemMessageSerializer::DEFAULT_ID, "");
    error.expect_err("the bytes are refused")
  };
  let mut create_with_failure = ProtoWriter::new();
  create_with_failure.varint::<1>(0);
  create_with_failure.bytes::<3>(&[]);
  for bytes in [&[][..], &[0x08], &[0x08, 10], &[0x08, 1], &[0x08, 6], &create_with_failure.finish()] {
    assert_eq!(read(bytes).kind(), SerializationErrorKind::NotSerializable, "{bytes:?}");
  }
}
