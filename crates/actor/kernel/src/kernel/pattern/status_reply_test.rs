// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for [`StatusReply`](super::StatusReply): the rendering and the
//! paths that keep an error's type.

use alloc::format;
use core::error::Error;
use core::fmt;

use super::StatusReply;
use crate::kernel::message::Message;
use crate::kernel::pattern::{ErrorMessage, StatusReplyAck};
use crate::kernel::sync::Arc;

// An error whose `Debug` and `Display` print only the message.
use core::any::{self, TypeId};
#[derive(PartialEq)]
struct Unnamed(&'static str);

impl fmt::Debug for Unnamed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl fmt::Display for Unnamed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl Error for Unnamed {}

#[test]
fn a_success_renders_its_value_and_keeps_it() {
  let reply = StatusReply::success("woho");
  assert!(reply.is_success() && !reply.is_error());
  assert_eq!(format!("{reply:?}"), "Success(\"woho\")");
  assert_eq!(reply.get_value().ok(), Some(&"woho"));
  assert!(reply.get_error().is_none());
  assert_eq!(reply.into_result().ok(), Some("woho"));
  assert_eq!(StatusReply::ack().into_result().ok(), Some(StatusReplyAck));
}

#[test]
fn a_reply_without_a_type_argument_carries_a_message() {
  let reply: StatusReply = StatusReply::success(Message::new("woho"));
  assert_eq!(format!("{reply:?}"), format!("Success({:?})", reply.get_value().expect("a success")));
  let value = reply.into_result().expect("a success");
  assert_eq!(value.downcast_ref::<&'static str>(), Some(&"woho"));
}

#[test]
fn a_clone_shares_the_error_and_keeps_its_rendering() {
  let reply = StatusReply::<u32>::error(Unnamed("boo"));
  let clone = reply.clone();
  assert_eq!(format!("{clone:?}"), format!("{reply:?}"));
  assert_eq!(clone.error_type(), Some(any::type_name::<Unnamed>()));
  let (error, cloned) = (reply.into_result().expect_err("a failure"), clone.into_result().expect_err("a failure"));
  assert!(Arc::ptr_eq(&error, &cloned));
  assert_eq!(cloned.downcast_ref::<Unnamed>(), Some(&Unnamed("boo")));
}

#[test]
fn a_kept_error_renders_its_type_and_still_downcasts() {
  let name = any::type_name::<Unnamed>();
  for reply in [StatusReply::error(Unnamed("boo")), StatusReply::from_result_keep_error(Err::<(), _>(Unnamed("boo")))] {
    assert_eq!(format!("{reply:?}"), format!("Error({name}: boo)"));
    assert_eq!(reply.get_error().expect("a failure").downcast_ref::<Unnamed>(), Some(&Unnamed("boo")));
  }
}

#[test]
fn a_text_error_renders_its_text_and_downcasts_to_error_message() {
  for reply in [StatusReply::error_message("boo"), StatusReply::from_result(Err::<(), _>(Unnamed("boo")))] {
    assert_eq!(format!("{reply:?}"), "Error(boo)");
    assert!(reply.get_error().expect("a failure").downcast_ref::<ErrorMessage>().is_some());
  }
}

// An error whose `Debug` hides its value and whose `Display` shows it.
struct Redacted;

impl fmt::Debug for Redacted {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("<redacted>")
  }
}

impl fmt::Display for Redacted {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("example-sensitive-value")
  }
}

impl Error for Redacted {}

#[test]
fn a_kept_error_renders_through_its_own_debug_and_never_its_display() {
  let name = any::type_name::<Redacted>();
  for reply in [StatusReply::error(Redacted), StatusReply::from_result_keep_error(Err::<(), _>(Redacted))] {
    let rendered = format!("{reply:?}");
    assert!(rendered.contains(name), "rendered [{rendered}]");
    assert!(rendered.contains("<redacted>"), "rendered [{rendered}]");
    assert!(!rendered.contains("example-sensitive-value"), "rendered [{rendered}]");
  }
}

#[test]
fn a_message_holds_a_reply_of_a_message_or_an_acknowledgement() {
  let read = |message: Message| StatusReply::from_message(&message);
  for message in [Message::new(StatusReply::ack()), Message::new(StatusReply::success(Message::new(StatusReplyAck)))] {
    let value = read(message).and_then(|reply| reply.into_result().ok()).expect("a success");
    assert_eq!(value.downcast_ref::<StatusReplyAck>(), Some(&StatusReplyAck));
  }
  for message in [
    Message::new(StatusReply::<Message>::error(Unnamed("boo"))),
    Message::new(StatusReply::<StatusReplyAck>::error(Unnamed("boo"))),
  ] {
    let reply = read(message).expect("a status reply");
    assert_eq!(reply.error_type(), Some(any::type_name::<Unnamed>()));
    assert_eq!(reply.get_error().and_then(|error| error.downcast_ref()), Some(&Unnamed("boo")));
  }
  for message in [
    Message::new(StatusReply::success(42_u32)),
    Message::new(StatusReply::<u32>::error_message("boo")),
    Message::new(StatusReplyAck),
  ] {
    assert!(read(message).is_none());
  }
}

#[test]
fn an_acknowledgement_takes_the_type_that_its_receiver_names() {
  type Ack = StatusReply<StatusReplyAck>;
  let to_ack = |message| StatusReply::retyped(TypeId::of::<Ack>(), message);
  let to_default = |message| StatusReply::retyped(TypeId::of::<StatusReply>(), message);
  let default = || Message::new(StatusReply::success(Message::new(StatusReplyAck)));

  for message in [default(), Message::new(StatusReply::ack())] {
    assert!(to_ack(message.clone()).downcast_ref::<Ack>().is_some_and(StatusReply::is_success));
    let reply = to_default(message).try_into_inner::<StatusReply>().expect("the default form");
    assert!(reply.get_value().is_ok_and(|value| value.is::<StatusReplyAck>()));
  }
  let failed = to_ack(Message::new(StatusReply::<Message>::error(Unnamed("boo"))));
  let failed = failed.downcast_ref::<Ack>().expect("the type of the receiver");
  assert_eq!(failed.get_error().and_then(|error| error.downcast_ref()), Some(&Unnamed("boo")));
  assert_eq!(failed.error_type(), Some(any::type_name::<Unnamed>()));

  // Another value is no acknowledgement, and another receiver gets what was sent.
  assert!(to_ack(Message::new(StatusReply::success(Message::new(42_u32)))).is::<StatusReply>());
  assert!(to_ack(Message::new(42_u32)).is::<u32>());
  assert!(StatusReply::retyped(TypeId::of::<u32>(), default()).is::<StatusReply>());
}

#[test]
fn a_receiver_that_names_the_value_takes_it_out_of_its_message() {
  let sent = || Message::new(StatusReply::success(Message::new(42_u32)));
  let read = |message: &Message| StatusReply::<u32>::typed_from_message(message).map(StatusReply::into_result);
  assert!(matches!(read(&sent()), Some(Ok(42))));
  assert!(matches!(read(&Message::new(StatusReply::success(42_u32))), Some(Ok(42))));
  assert!(read(&Message::new(StatusReply::success(Message::new("woho")))).is_none());
  assert!(read(&Message::new(42_u32)).is_none());

  assert!(matches!(StatusReply::<u32>::try_from_message(sent()).map(StatusReply::into_result), Ok(Ok(42))));
  let shared = sent();
  let refused = StatusReply::<u32>::try_from_message(shared.clone()).expect_err("others hold the value");
  assert!(matches!(read(&refused), Some(Ok(42))), "the refused message keeps its value");
  assert!(matches!(read(&shared), Some(Ok(42))), "the shared handle keeps its value");

  let failed = Message::new(StatusReply::<Message>::error(Unnamed("boo")));
  for reply in [StatusReply::typed_from_message(&failed), StatusReply::<u32>::try_from_message(failed.clone()).ok()] {
    let reply = reply.expect("a failed reply has no value to cast");
    assert_eq!(reply.get_error().and_then(|error| error.downcast_ref()), Some(&Unnamed("boo")));
    assert_eq!(reply.error_type(), Some(any::type_name::<Unnamed>()));
  }
}

#[test]
fn a_refused_message_is_shared_or_has_another_type() {
  let is_u32 = StatusReply::<u32>::is_typed_in;
  let in_message = |value| Message::new(StatusReply::success(value));
  let value = Message::new(42_u32);
  let typed = Message::new(StatusReply::success(42_u32));
  for (message, _held) in [(in_message(value.clone()), value), (typed.clone(), typed)] {
    let refused = StatusReply::<u32>::try_from_message(message).expect_err("others hold the value");
    assert!(is_u32(&refused));
  }
  for message in [in_message(Message::new("woho")), Message::new(StatusReply::ack()), Message::new(42_u32)] {
    let refused = StatusReply::<u32>::try_from_message(message).expect_err("no reply for a `u32`");
    assert!(!is_u32(&refused));
  }
}

#[test]
fn a_shared_error_is_taken_with_its_type() {
  let in_message = Message::new(StatusReply::<Message>::error(Unnamed("boo")));
  let acknowledgement = Message::new(StatusReply::<StatusReplyAck>::error(Unnamed("boo")));
  let typed = Message::new(StatusReply::<u32>::error(Unnamed("boo")));
  for shared in [in_message, acknowledgement, typed] {
    let reply = StatusReply::<u32>::try_from_message(shared.clone()).expect("an error needs no value");
    assert!(StatusReply::<u32>::is_typed_in(&shared));
    assert_eq!(reply.get_error().and_then(|error| error.downcast_ref()), Some(&Unnamed("boo")));
    assert_eq!(reply.error_type(), Some(any::type_name::<Unnamed>()));
  }
  assert!(StatusReply::success(42_u32).failed_copy().is_none());
}

#[test]
fn a_shared_message_or_acknowledgement_is_taken() {
  let shared = Message::new(StatusReply::success(Message::new(42_u32)));
  let reply = StatusReply::<Message>::try_from_message(shared.clone()).map(StatusReply::into_result);
  assert!(matches!(reply, Ok(Ok(value)) if value.is::<u32>()));
  assert!(StatusReply::<u32>::is_typed_in(&shared));
  let shared = Message::new(StatusReply::ack());
  let reply = StatusReply::<StatusReplyAck>::try_from_message(shared.clone()).map(StatusReply::into_result);
  assert!(matches!(reply, Ok(Ok(StatusReplyAck))));
  for reply in [StatusReply::<Message>::try_from_message(shared.clone()).ok(), StatusReply::typed_from_message(&shared)]
  {
    assert!(matches!(reply.map(StatusReply::into_result), Some(Ok(value)) if value.is::<StatusReplyAck>()));
  }
}
