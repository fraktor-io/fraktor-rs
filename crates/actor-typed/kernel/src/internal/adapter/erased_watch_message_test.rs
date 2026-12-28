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

extern crate std;

use alloc::boxed::Box;
use core::any::{type_name, Any};
use std::format;

use fraktor_actor_kernel::kernel::message::Message;

use super::ErasedWatchMessage;

#[derive(Debug, PartialEq)]
struct Notice(u32);

fn never_eq(_: &(dyn Any + Send), _: &(dyn Any + Send)) -> bool {
  false
}

#[test]
fn an_envelope_renders_the_type_of_its_message() {
  let envelope = ErasedWatchMessage::new(Box::new(Notice(7)), never_eq, ErasedWatchMessage::describe_type::<Notice>);
  assert_eq!(format!("{envelope}"), type_name::<Notice>());
}

#[test]
fn an_envelope_with_debug_renders_the_value_and_keeps_it() {
  let envelope = ErasedWatchMessage::new(Box::new(Notice(7)), never_eq, ErasedWatchMessage::describe_debug::<Notice>);
  assert_eq!(format!("{envelope}"), "Notice(7)");
  let message = envelope.take().expect("rendering puts the message back");
  assert_eq!(message.downcast_ref::<Notice>(), Some(&Notice(7)));
}

#[test]
fn an_emptied_envelope_with_debug_renders_the_type_of_its_message() {
  let envelope = ErasedWatchMessage::new(Box::new(Notice(7)), never_eq, ErasedWatchMessage::describe_debug::<Notice>);
  drop(envelope.take());
  assert_eq!(format!("{envelope}"), type_name::<Notice>());
}

fn by_identity<T: Send + 'static>(message: T) -> ErasedWatchMessage {
  ErasedWatchMessage::new(Box::new(message), ErasedWatchMessage::same_object, ErasedWatchMessage::describe_any::<T>)
}

#[test]
fn messages_without_equality_are_the_same_only_as_handles_of_one_object() {
  let message = Message::new(Notice(7));
  assert!(by_identity(message.clone()) == by_identity(message.clone()));
  assert!(by_identity(message.clone()) != by_identity(Message::new(Notice(7))));
  assert!(by_identity(message) != by_identity(Notice(7)));
  assert!(by_identity(Notice(7)) != by_identity(Notice(7)));
}

#[test]
fn a_message_without_equality_renders_what_it_carries() {
  assert_eq!(format!("{}", by_identity(Notice(7))), type_name::<Notice>());
  assert_eq!(format!("{}", by_identity(Message::new(Notice(7)))), type_name::<Notice>());
  assert_eq!(format!("{}", by_identity(Message::with_display("seven"))), "seven");
}
