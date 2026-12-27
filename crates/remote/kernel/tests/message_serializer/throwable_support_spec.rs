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

//! Ports the exceptions of `MiscMessageSerializerSpec.scala:52-107, 151-160, 194-207`, and checks what
//! `ThrowableSupport.scala:36-124` makes of the failures that a peer sends.

use std::error::Error;

use fraktor_actor_kernel::kernel::{
  actor::{
    error::{ActorInitializationError, ActorKilledError, InvalidActorNameError, InvalidMessageError},
    supervision::{ActorError, StackTraceElement, Throwable},
    Kill, Status,
  },
  dispatch::{RestartCause, SystemMessage},
  message::Message,
  pattern::StatusReply,
  routing::{AskTimeoutException, TimeoutException},
  serialization::{SerializationError, SerializationErrorKind, SerializerId},
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::{MiscMessageSerializer, SystemMessageSerializer, ThrowableNotSerializableException},
};

use crate::{
  start_system_with,
  support::{failure_setup, BoundError, UnboundError},
  Fixture, TestError,
};

const NAME: &str = MiscMessageSerializer::NAME;
const TIMEOUT: &str = "java.util.concurrent.TimeoutException";

fn fixture() -> Fixture {
  Fixture::of(start_system_with(failure_setup()))
}

/// Sends a failure through its bytes, and returns it if its type is the same.
fn round_trip<T: Error + Clone + Send + Sync + 'static>(error: T) -> T {
  let fixture = fixture();
  let written = fixture.serialize(NAME, &Message::new(error));
  assert_eq!((written.serializer_id().value(), written.manifest()), (16, "F"));
  fixture.deserialize(&written).downcast_ref::<T>().expect("the type is kept").clone()
}

/// The fields of `ContainerFormats.Payload`.
fn payload(enclosed: &[u8], manifest: &str) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(enclosed);
  writer.varint::<2>(16);
  writer.bytes::<4>(manifest.as_bytes());
  writer.finish()
}

/// The fields of `ContainerFormats.StackTraceElement`, without field `left_out`.
fn stack_trace_element(left_out: u32) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  if left_out != 1 {
    writer.bytes::<1>(b"com.example.Peer");
  }
  if left_out != 2 {
    writer.bytes::<2>(b"receive");
  }
  if left_out != 3 {
    writer.bytes::<3>(b"");
  }
  if left_out != 4 {
    // A native method has the line -2.
    writer.varint::<4>(-2_i64 as u64);
  }
  writer.finish()
}

fn frame(class_name: &str, cause: Option<&[u8]>, element: Option<&[u8]>) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(class_name.as_bytes());
  writer.bytes::<2>(b"err");
  if let Some(cause) = cause {
    writer.bytes::<3>(cause);
  }
  if let Some(element) = element {
    writer.bytes::<4>(element);
    writer.bytes::<4>(element);
  }
  writer.finish()
}

fn read(fixture: &Fixture, bytes: &[u8]) -> Result<Message, SerializationError> {
  fixture.serialization.deserialize(bytes, MiscMessageSerializer::DEFAULT_ID, "F")
}

fn assert_replaced(message: &Message, class_name: &str) {
  let replacement = message.downcast_ref::<ThrowableNotSerializableException>().expect("the replacement");
  assert_eq!((replacement.original_message(), replacement.original_class_name()), ("err", class_name));
}

fn assert_malformed(fixture: &Fixture, bytes: &[u8]) {
  assert_eq!(read(fixture, bytes).expect_err("malformed").kind(), SerializationErrorKind::NotSerializable);
}

/// Lines 100-101. An error of this system has no stack trace.
#[test]
fn test_exception() {
  let read = round_trip(BoundError::new("err".to_owned()));
  assert_eq!(read.to_string(), "err");
  assert!(read.source().is_none());
}

/// Line 102.
#[test]
fn test_exception_with_cause() {
  let cause = BoundError::new("cause".to_owned());
  let read = round_trip(BoundError::caused("err3".to_owned(), ActorError::from(cause)));
  assert_eq!(read.to_string(), "err3");
  let cause = read.source().expect("a cause").downcast_ref::<BoundError>().expect("the type of the cause is kept");
  assert_eq!(cause.to_string(), "cause");
}

/// Lines 103-104.
#[test]
fn timeout_exceptions() {
  assert_eq!(round_trip(TimeoutException::new("err")), TimeoutException::new("err"));
  assert_eq!(round_trip(AskTimeoutException::new("err")), AskTimeoutException::new("err"));
  let read = round_trip(AskTimeoutException::caused("err", TimeoutException::new("cause").into()));
  let cause = read.cause().and_then(ActorError::downcast_ref::<TimeoutException>);
  assert_eq!((read.message(), cause), ("err", Some(&TimeoutException::new("cause"))));
}

/// `ThrowableSupport.scala:45-46`: `getCause` of every link is written, also when the
/// link got its cause after it was made.
#[test]
fn a_cause_that_was_given_to_a_cause_is_written_too() {
  let given = |middle: ActorError| middle.with_cause(TimeoutException::new("leaf").into());
  let below = |read: &ActorError| {
    let leaf = read.cause().and_then(ActorError::downcast_ref::<TimeoutException>);
    (read.to_string(), leaf.map(ToString::to_string))
  };
  let expected = ("middle".to_owned(), Some("leaf".to_owned()));

  let read = round_trip(AskTimeoutException::caused("top", given(AskTimeoutException::new("middle").into())));
  let middle = read.cause().expect("a cause");
  assert!(middle.is::<AskTimeoutException>());
  assert_eq!(below(middle), expected);

  let cause = given(ActorInitializationError::new("middle".to_owned()).into());
  let read = round_trip(AskTimeoutException::caused("top", cause));
  let middle = read.cause().expect("a cause");
  assert!(middle.is::<ActorInitializationError>());
  assert_eq!(below(middle), expected);

  let fixture = fixture();
  let cause = given(AskTimeoutException::new("middle").into());
  let sent = ActorInitializationError::from_parts(None, "top".to_owned(), Some(cause));
  let read = fixture.round_trip(NAME, &Message::new(sent));
  let read = read.downcast_ref::<ActorInitializationError>().expect("the type is kept");
  assert_eq!(below(read.cause().expect("a cause")), expected);
}

/// `reference.conf:67-69`, and the causes of a `Status.Failure` and a `Recreate`.
#[test]
fn the_failures_of_the_actor_module_keep_their_types() {
  assert_eq!(round_trip(ActorKilledError::new("err")), ActorKilledError::new("err"));
  let name = InvalidActorNameError::name_taken("a");
  assert_eq!(round_trip(name.clone()), name);
  assert_eq!(round_trip(InvalidMessageError::null_message()), InvalidMessageError::null_message());

  let fixture = fixture();
  let read = fixture.round_trip(NAME, &Message::new(Status::failure(ActorKilledError::new("Stopped"))));
  let cause = read.downcast_ref::<Status>().and_then(Status::cause).expect("a cause");
  assert_eq!(cause.downcast_ref::<ActorKilledError>().map(ActorKilledError::message), Some("Stopped"));
}

/// The layout of `ContainerFormats.proto:69-74`, byte by byte.
#[test]
fn the_bytes_are_those_of_the_wire_format() {
  let fixture = fixture();
  let written = fixture.serialize(NAME, &Message::new(TimeoutException::new("err")));
  let expected = [&[0x0a, 37], TIMEOUT.as_bytes(), &[0x12, 3], b"err"].concat();
  assert_eq!(written.message(), expected);

  let cause = TimeoutException::new("err");
  let written = fixture.serialize(NAME, &Message::new(BoundError::caused("err".to_owned(), ActorError::from(cause))));
  assert_eq!(written.message(), frame(BoundError::NAME, Some(&payload(&expected, "F")), None));
}

/// Line 110 and line 151.
#[test]
fn status_failure_and_status_reply_error() {
  let fixture = fixture();
  let error = BoundError::new("err".to_owned());
  let read = fixture.round_trip(NAME, &Message::new(Status::failure(error.clone())));
  let cause = read.downcast_ref::<Status>().and_then(Status::cause).expect("a cause");
  assert_eq!(cause.downcast_ref::<BoundError>().expect("the type is kept").to_string(), "err");

  let read = fixture.round_trip(NAME, &Message::new(StatusReply::error(error)));
  let error = read.downcast_ref::<StatusReply>().and_then(StatusReply::get_error).expect("an error");
  assert_eq!(error.downcast_ref::<BoundError>().expect("the type is kept").to_string(), "err");
}

/// `SystemMessageSerializer.scala:34-112` encloses the same payloads.
#[test]
fn a_restart_keeps_the_type_of_its_cause() {
  let cause = RestartCause::new(ActorError::from(BoundError::new("err".to_owned())));
  let sent = Message::new(SystemMessage::Recreate { cause });
  let read = fixture().round_trip(SystemMessageSerializer::NAME, &sent);
  let Some(SystemMessage::Recreate { cause }) = read.downcast_ref::<SystemMessage>() else {
    panic!("no Recreate: {read:?}");
  };
  assert_eq!(cause.with_ref(|error: &BoundError| error.to_string()), Ok(Some("err".to_owned())));
}

/// A failure with the elements of a stack trace, the last of which is of a native method.
fn traced_frame(class_name: &str, cause: Option<&[u8]>, top_line: i64) -> Vec<u8> {
  let mut top = ProtoWriter::new();
  top.bytes::<1>(b"com.example.Shop");
  top.bytes::<2>(b"order");
  top.bytes::<3>(b"Shop.scala");
  top.varint::<4>(top_line as u64);
  let mut bytes = frame(class_name, cause, None);
  for element in [top.finish(), stack_trace_element(0)] {
    let mut writer = ProtoWriter::new();
    writer.bytes::<4>(&element);
    bytes.extend(writer.finish());
  }
  bytes
}

/// `ThrowableSupport.scala:44-63, 112-124`: the elements that arrive are set on the failure, on its cause
/// too, and are written when the failure is sent again.
#[test]
fn a_received_stack_trace_is_sent_again() {
  let fixture = fixture();
  let resent = |serializer: &str, id: SerializerId, manifest: &str, bytes: &[u8]| {
    let message = fixture.serialization.deserialize(bytes, id, manifest).expect("a failure");
    fixture.serialize(serializer, &message).message().to_vec()
  };
  let caused = traced_frame(BoundError::NAME, Some(&payload(&traced_frame(TIMEOUT, None, 7), "F")), 42);
  for bytes in [
    traced_frame(TIMEOUT, None, 42),
    traced_frame("org.apache.pekko.pattern.AskTimeoutException", None, 42),
    traced_frame(BoundError::NAME, None, 42),
    caused.clone(),
  ] {
    assert_eq!(resent(NAME, MiscMessageSerializer::DEFAULT_ID, "F", &bytes), bytes);
  }

  // The messages that enclose a failure: `Status.Failure`, an error of a `StatusReply` and `Recreate`.
  let error = || BoundError::new("err".to_owned());
  let restart = SystemMessage::Recreate { cause: RestartCause::new(ActorError::from(error())) };
  for (serializer, message) in [
    (NAME, Message::new(Status::failure(error()))),
    (NAME, Message::new(StatusReply::error(error()))),
    (SystemMessageSerializer::NAME, Message::new(restart)),
  ] {
    let written = fixture.serialize(serializer, &message);
    let plain = payload(&frame(BoundError::NAME, None, None), "F");
    let bytes = with_enclosed(written.message(), &plain, &payload(&caused, "F"));
    assert_eq!(resent(serializer, written.serializer_id(), written.manifest(), &bytes), bytes);
  }
}

/// `ThrowableSupport.scala:112-124`: the four fields of an element, and no file for an empty text.
#[test]
fn a_rebuilt_failure_has_the_elements_that_arrived() {
  let cause = payload(&traced_frame(TIMEOUT, None, -1), "F");
  let message = read(&fixture(), &traced_frame(BoundError::NAME, Some(&cause), 42)).expect("a failure");
  let error = message.downcast_ref::<BoundError>().expect("the type is kept");
  let shop = |line| StackTraceElement::new("com.example.Shop", "order", Some("Shop.scala".to_owned()), line);
  let native = StackTraceElement::new("com.example.Peer", "receive", None, -2);
  assert_eq!(error.stack_trace(), [shop(42), native.clone()]);
  let cause = error.source().and_then(<dyn Error>::downcast_ref::<TimeoutException>).expect("the cause");
  assert_eq!(cause.stack_trace(), [shop(-1), native]);

  let [top, last] = error.stack_trace() else { panic!("two elements") };
  assert_eq!((top.class_name(), top.method_name()), ("com.example.Shop", "order"));
  assert_eq!((top.file_name(), top.line_number()), (Some("Shop.scala"), 42));
  assert_eq!((last.file_name(), last.line_number()), (None, -2));
  // The text of the failure stays the one of the sender, and its `Debug` shows the elements.
  assert_eq!(error.to_string(), "err");
  assert!(format!("{error:?}").contains("Shop.scala"));
}

/// The line that a stack trace shows for an element.
#[test]
fn an_element_is_shown_with_its_place() {
  let shown =
    |file: Option<&str>, line| StackTraceElement::new("Shop", "order", file.map(str::to_owned), line).to_string();
  assert_eq!(shown(Some("Shop.scala"), 42), "Shop.order(Shop.scala:42)");
  assert_eq!(shown(Some("Shop.scala"), -1), "Shop.order(Shop.scala)");
  assert_eq!(shown(None, 42), "Shop.order(Unknown Source)");
  assert_eq!(shown(None, -2), "Shop.order(Native Method)");
}

/// Replaces the payload `plain` that ends `bytes` with `traced`, and the length before it, if there is one.
fn with_enclosed(bytes: &[u8], plain: &[u8], traced: &[u8]) -> Vec<u8> {
  let start = bytes.len() - plain.len();
  assert_eq!(&bytes[start..], plain);
  if start == 0 {
    return traced.to_vec();
  }
  let mut length = ProtoWriter::new();
  length.bytes::<1>(plain);
  let length = length.finish().len() - plain.len() - 1;
  let key = bytes[start - length - 1];
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(traced);
  let mut enclosed = writer.finish();
  enclosed[0] = key;
  [&bytes[..start - length - 1], &enclosed].concat()
}

/// Line 111, and `WrappedPayloadSupport.scala:69-82`.
#[test]
fn a_cause_without_a_serializer_is_replaced() {
  let fixture = fixture();
  let send = |cause: ActorError| {
    let sent = BoundError::caused("err".to_owned(), cause);
    let read = fixture.round_trip(NAME, &Message::new(sent));
    let cause = read.downcast_ref::<BoundError>().expect("the type is kept").source().expect("a cause");
    cause.downcast_ref::<ThrowableNotSerializableException>().expect("the replacement").clone()
  };
  let named = send(ActorError::from(UnboundError::new("exc".to_owned())));
  assert_eq!((named.original_message(), named.original_class_name()), ("exc", UnboundError::NAME));
  let stranger = send(ActorError::from(TestError("exc")));
  assert_eq!((stranger.original_message(), stranger.original_class_name()), ("exc", "java.lang.Throwable"));
}

/// `ThrowableSupport.scala:72-109`.
#[test]
fn a_failure_that_cannot_be_rebuilt_is_replaced() {
  let fixture = fixture();
  let replaced = |bytes: &[u8], class_name: &str| {
    assert_replaced(&read(&fixture, bytes).expect("no error"), class_name);
  };
  replaced(&frame("com.example.Stranger", None, None), "com.example.Stranger");
  replaced(&frame(UnboundError::NAME, None, None), "unknown");
  // The name of a class that is no failure, and of one without a constructor for a text.
  replaced(&frame("org.apache.pekko.Done", None, None), "org.apache.pekko.Done");
  let without = "org.apache.pekko.actor.ActorInitializationException";
  replaced(&frame(without, None, None), without);
  // A cause that the class does not take, one that is no failure, and one that cannot be read.
  let cause = payload(&frame(TIMEOUT, None, None), "F");
  replaced(&frame(TIMEOUT, Some(&cause), None), TIMEOUT);
  replaced(&frame(BoundError::NAME, Some(&payload(&[], "K")), None), BoundError::NAME);
  replaced(&frame(BoundError::NAME, Some(&payload(&[], "INVALID")), None), BoundError::NAME);
  replaced(&frame(BoundError::NAME, Some(&payload(&[], "F")), None), BoundError::NAME);
  assert!(fixture.serialization.deserialize(&[], MiscMessageSerializer::DEFAULT_ID, "K").expect("read").is::<Kill>());
}

/// `ThrowableSupport.scala:93-98`: `getMessage` of a message without the field is empty.
#[test]
fn a_failure_without_a_text_is_rebuilt() {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(TIMEOUT.as_bytes());
  let message = read(&fixture(), &writer.finish()).expect("no field is missing");
  assert_eq!(message.downcast_ref::<TimeoutException>(), Some(&TimeoutException::new("")));
}

/// `ThrowableSupport.scala:68-70`: the bytes are parsed before anything is replaced.
#[test]
fn malformed_failures_are_refused() {
  let fixture = fixture();
  assert_malformed(&fixture, &[]);
  let whole = frame(TIMEOUT, None, Some(&stack_trace_element(0)));
  assert!(read(&fixture, &whole).expect("a whole failure").is::<TimeoutException>());
  // Every field ends within the bytes only at the ends of the fields.
  let ends: Vec<usize> = (1..whole.len()).filter(|end| read(&fixture, &whole[..*end]).is_ok()).collect();
  let element = stack_trace_element(0).len() + 2;
  assert_eq!(ends, [39, 44, 44 + element]);
  // The parser comes first, so a class that is not known does not excuse the bytes.
  for class_name in [TIMEOUT, "com.example.Stranger"] {
    for left_out in 1..=4 {
      assert_malformed(&fixture, &frame(class_name, None, Some(&stack_trace_element(left_out))));
    }
    assert_malformed(&fixture, &frame(class_name, Some(&[]), None));
    assert_malformed(&fixture, &frame(class_name, Some(&[0x0a, 0]), None));
    assert_malformed(&fixture, &frame(class_name, Some(&[0x10, 16]), None));
  }
}

/// `NestedDeserialization.scala:51-61` refuses the cause below the bound, and `ThrowableSupport.scala:106`
/// catches that.
#[test]
fn a_chain_of_causes_ends_at_the_nesting_bound() {
  let bytes = (0..100)
    .fold(frame(BoundError::NAME, None, None), |inner, _| frame(BoundError::NAME, Some(&payload(&inner, "F")), None));
  let message = read(&fixture(), &bytes).expect("a failure");
  let mut error: &(dyn Error + 'static) = message.downcast_ref::<BoundError>().expect("the first failure");
  let mut kept = 1;
  while let Some(cause) = error.source() {
    error = cause;
    kept += 1;
  }
  assert_eq!(kept, 32);
  assert!(error.is::<ThrowableNotSerializableException>());
}

/// `reference.conf:112`: without a binding a failure has no serializer, although its class is registered.
#[test]
fn registration_is_no_binding() {
  let error =
    fixture().serialization.serialize(&Message::new(UnboundError::new("err".to_owned()))).expect_err("unbound");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}
