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

//! What crosses the wire for a failure in another message, by what the settings bind to `java.lang.Throwable`
//! (`reference.conf:99-112`, `WrappedPayloadSupport.scala:60-94`, `ThrowableSupport.scala:72-110`).

use std::error::Error;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_selection::ActorSelectionMessage,
    error::{ActorInitializationError, ActorKilledError},
    supervision::ActorError,
    ActorIdentity, Identify, Status,
  },
  dispatch::{Failure, RestartCause, SystemMessage},
  message::Message,
  pattern::StatusReply,
  serialization::{SerializationErrorKind, SerializationSettings},
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::{JavaOptional, MessageSerializer, MiscMessageSerializer, ThrowableNotSerializableError},
};

use crate::{
  start_system_with,
  support::{failure_setup, BoundError, UnboundError},
  Fixture,
};

const KILLED: &str = "org.apache.pekko.actor.ActorKilledException";
const SERIALIZABLE: &str = "java.io.Serializable";
const THROWABLE: &str = "java.lang.Throwable";

/// The rows of the test types: `BoundError` has its own, `UnboundError` has none, and the row of
/// `ActorKilledException` is removed.
fn settings() -> SerializationSettings {
  SerializationSettings::default().with_binding(BoundError::NAME, "pekko-misc").with_binding(KILLED, "none")
}

fn fixture(settings: SerializationSettings) -> Fixture {
  Fixture::of(start_system_with(failure_setup().with_setup(settings)))
}

/// Every message of `MiscMessageSerializer.scala:90-164` and `SystemMessageSerializer.scala:29-90` that can
/// enclose a failure.
fn enclosing<E>(failure: &E, child: ActorRef) -> Vec<Message>
where
  E: Error + Clone + Into<ActorError> + Send + Sync + 'static,
{
  let cause = || -> ActorError { failure.clone().into() };
  let message = || Message::new(failure.clone());
  let initialization = || ActorInitializationError::from_parts(None, "start".to_owned(), Some(cause()));
  vec![
    Message::new(Status::failure(failure.clone())),
    Message::new(Status::success_message(message())),
    Message::new(StatusReply::<Message>::error(failure.clone())),
    Message::new(StatusReply::success(message())),
    Message::new(Identify::from_message(message())),
    Message::new(ActorIdentity::new(failure.clone(), None)),
    Message::new(Some(message())),
    Message::new(JavaOptional::of(message()).expect("a value")),
    Message::new(BoundError::caused("top".to_owned(), cause())),
    Message::new(initialization()),
    Message::new(SystemMessage::Create { failure: Some(initialization()) }),
    Message::new(SystemMessage::Recreate { cause: RestartCause::new(cause()) }),
    Message::new(SystemMessage::Resume { cause: Some(RestartCause::new(cause())) }),
    Message::new(SystemMessage::Failed { failure: Box::new(Failure::new(child, cause())), uid: 1 }),
  ]
}

/// Returns the failure of type `E` in a message of [`enclosing`].
fn enclosed<E: Error + Clone + Send + Sync + 'static>(message: &Message) -> Option<E> {
  let of_error = |error: &(dyn Error + 'static)| error.downcast_ref::<E>().cloned();
  let of_message = |message: &Message| message.downcast_ref::<E>().cloned();
  let of_cause = |cause: Option<&ActorError>| cause?.downcast_ref::<E>().cloned();
  if let Some(status) = message.downcast_ref::<Status>() {
    return status.value().map_or_else(|| of_error(status.cause()?), of_message);
  }
  if let Some(reply) = message.downcast_ref::<StatusReply>() {
    return reply.get_value().map_or_else(|error| of_error(error), of_message);
  }
  if let Some(identify) = message.downcast_ref::<Identify>() {
    return of_message(identify.message_id());
  }
  if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
    return of_message(identity.correlation_id());
  }
  if let Some(option) = message.downcast_ref::<Option<Message>>() {
    return of_message(option.as_ref()?);
  }
  if let Some(optional) = message.downcast_ref::<JavaOptional>() {
    return of_message(optional.get()?);
  }
  if let Some(caused) = message.downcast_ref::<BoundError>() {
    return of_error(caused.source()?);
  }
  if let Some(initialization) = message.downcast_ref::<ActorInitializationError>() {
    return of_cause(initialization.cause());
  }
  match message.downcast_ref::<SystemMessage>()? {
    | SystemMessage::Create { failure } => of_cause(failure.as_ref()?.cause()),
    | SystemMessage::Recreate { cause } => cause.with_ref(E::clone).expect("nobody else reads it"),
    | SystemMessage::Resume { cause } => cause.as_ref()?.with_ref(E::clone).expect("nobody else reads it"),
    | SystemMessage::Failed { failure, .. } => failure.with_cause_ref(E::clone).expect("nobody else reads it"),
    | other => panic!("no failure in {other:?}"),
  }
}

fn round_trip(fixture: &Fixture, message: &Message) -> Message {
  let bound = fixture.serialization.find_serializer_for(message).expect("a row of remoting");
  fixture.round_trip(bound.class_name(), message)
}

fn assert_replaced_everywhere<E>(fixture: &mut Fixture, failure: &E, class_name: &str)
where
  E: Error + Clone + Into<ActorError> + Send + Sync + 'static,
{
  for message in enclosing(failure, fixture.actor()) {
    let read = round_trip(fixture, &message);
    let replacement =
      enclosed::<ThrowableNotSerializableError>(&read).unwrap_or_else(|| panic!("no replacement in {read:?}"));
    let names = (replacement.original_message(), replacement.original_class_name());
    assert_eq!(names, (failure.to_string().as_str(), class_name), "{message:?}");
  }
}

/// `reference.conf:99-112`: whatever `java.io.Serializable` is bound to.
#[test]
fn a_failure_that_only_the_java_serializer_takes_crosses_the_wire_as_the_replacement() {
  for serializable in ["java", "bytes", "none"] {
    let mut fixture = fixture(settings().with_binding(SERIALIZABLE, serializable));
    assert_replaced_everywhere(&mut fixture, &UnboundError::new("err".to_owned()), UnboundError::NAME);
    assert_replaced_everywhere(&mut fixture, &ActorKilledError::new("killed".to_owned()), KILLED);
  }
}

#[test]
fn a_failure_with_a_serializer_of_its_own_keeps_its_type() {
  let mut fixture = fixture(settings());
  for message in enclosing(&BoundError::new("err".to_owned()), fixture.actor()) {
    let read = round_trip(&fixture, &message);
    let failure = enclosed::<BoundError>(&read).unwrap_or_else(|| panic!("another type in {read:?}"));
    assert_eq!(failure.to_string(), "err");
  }
}

/// `WrappedPayloadSupport.scala:66`: the lookup fails before anything is replaced.
#[test]
fn a_failure_that_no_row_covers_is_not_replaced() {
  let settings = settings().with_binding(THROWABLE, "none").with_binding(SERIALIZABLE, "none");
  let mut fixture = fixture(settings);
  for message in enclosing(&UnboundError::new("err".to_owned()), fixture.actor()) {
    let error = fixture.serialization.serialize(&message).expect_err("no serializer");
    assert_eq!(error.kind(), SerializationErrorKind::NotSerializable, "{message:?}");
  }
}

/// `WrappedPayloadSupport.scala:77-79`: the replacement needs a serializer too.
#[test]
fn without_a_serializer_for_the_replacement_an_enclosed_failure_is_refused() {
  let replacement = "org.apache.pekko.remote.serialization.ThrowableNotSerializableException";
  let mut fixture = fixture(settings().with_binding(replacement, "none"));
  for message in enclosing(&UnboundError::new("err".to_owned()), fixture.actor()) {
    let error = fixture.serialization.serialize(&message).expect_err("the Java serializer refuses");
    assert_eq!(error.kind(), SerializationErrorKind::JavaSerializationDisabled, "{message:?}");
  }
}

/// `MessageSerializer.scala:55-66`, `MessageContainerSerializer.scala:43-53`: these two call the serializer of
/// the message and replace nothing.
#[test]
fn a_failure_that_is_the_message_itself_or_is_sent_to_a_selection_is_refused() {
  let fixture = fixture(settings());
  let failure = || Message::new(UnboundError::new("err".to_owned()));
  let selection = Message::new(ActorSelectionMessage::new(failure(), Vec::new(), false));
  for message in [failure(), selection] {
    let error = fixture.serialization.serialize(&message).expect_err("the Java serializer refuses");
    assert_eq!(error.kind(), SerializationErrorKind::JavaSerializationDisabled, "{message:?}");
  }

  let error = MessageSerializer::new(fixture.system.downgrade(), 128).serialize(&failure()).expect_err("refused");
  let text = error.message();
  assert!(text.contains("using serializer [org.apache.pekko.serialization.DisabledJavaSerializer]"), "{text}");
}

/// `ThrowableSupport.scala:77-88, 106-109`: only the Java serializer hides the name of the class. Any other
/// serializer lets the receiver rebuild the failure, and without one the replacement keeps the name.
#[test]
fn a_received_failure_is_read_by_what_takes_its_class() {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(UnboundError::NAME.as_bytes());
  writer.bytes::<2>(b"err");
  let bytes = writer.finish();
  let read = |throwable: &str, serializable: &str| {
    let settings = settings().with_binding(THROWABLE, throwable).with_binding(SERIALIZABLE, serializable);
    fixture(settings).serialization.deserialize(&bytes, MiscMessageSerializer::DEFAULT_ID, "F").expect("a failure")
  };
  for (throwable, serializable, name) in
    [("java", "bytes", "unknown"), ("none", "java", "unknown"), ("none", "none", UnboundError::NAME)]
  {
    let message = read(throwable, serializable);
    let replacement = message.downcast_ref::<ThrowableNotSerializableError>().expect("the replacement");
    assert_eq!((replacement.original_message(), replacement.original_class_name()), ("err", name));
  }
  for (throwable, serializable) in [("bytes", "java"), ("none", "bytes")] {
    let message = read(throwable, serializable);
    assert_eq!(message.downcast_ref::<UnboundError>().expect("the type is kept").to_string(), "err");
  }
}
