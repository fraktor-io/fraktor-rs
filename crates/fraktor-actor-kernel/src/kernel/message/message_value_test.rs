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

//! Unit tests for [`Message`](super::Message).

use super::Message;
use alloc::{format, string::String};

#[test]
fn a_static_string_equals_the_same_text() {
  let message = Message::new("hello world");

  assert_eq!(message, *"hello world");
}

#[test]
fn a_static_string_differs_from_other_text() {
  let message = Message::new("hello world");

  assert_ne!(message, *"goodbye");
}

#[test]
fn a_non_string_payload_never_equals_text() {
  let message = Message::new(42_u32);

  assert_ne!(message, *"42");
}

#[test]
fn downcast_returns_the_payload_of_the_matching_type() {
  let message = Message::new(42_u32);

  assert_eq!(message.downcast_ref::<u32>(), Some(&42));
  assert_eq!(message.downcast_ref::<i64>(), None);
}

#[test]
fn debug_shows_the_text_of_a_static_string() {
  let message = Message::new("hello world");

  assert_eq!(format!("{message:?}"), "\"hello world\"");
}

#[derive(Debug, PartialEq, Eq)]
struct UniquePayload(u32);

#[test]
fn try_into_inner_unwraps_a_unique_non_clone_payload() {
  let message = Message::new(UniquePayload(7));

  assert_eq!(message.try_into_inner::<UniquePayload>().ok(), Some(UniquePayload(7)));
}

#[test]
fn try_into_inner_keeps_message_on_type_mismatch_or_shared_clone() {
  let message = Message::new(UniquePayload(7));
  let message = message.try_into_inner::<u32>().expect_err("wrong type must return Err(self)");
  let shared = message.clone();
  let returned = message.try_into_inner::<UniquePayload>().expect_err("shared clone must return Err(self)");

  assert_eq!(returned.downcast_ref::<UniquePayload>(), Some(&UniquePayload(7)));
  assert_eq!(shared.downcast_ref::<UniquePayload>(), Some(&UniquePayload(7)));
}

#[test]
fn try_into_erased_payload_preserves_a_shared_message() {
  let message = Message::new(UniquePayload(7));
  let shared = message.clone();
  let returned = message.try_into_erased_payload().expect_err("shared clone must return Err(self)");

  assert_eq!(returned.downcast_ref::<UniquePayload>(), Some(&UniquePayload(7)));
  assert_eq!(shared.downcast_ref::<UniquePayload>(), Some(&UniquePayload(7)));
  drop(shared);
  let owned = returned.try_into_erased_payload().expect("message is owned once the other handle is dropped");
  assert_eq!(*owned.downcast::<UniquePayload>().expect("the original payload type"), UniquePayload(7));
}

#[test]
fn display_text_formats_display_strings_integers_and_booleans() {
  assert_eq!(Message::with_display(7_u32).display_text(), "7");
  assert_eq!(Message::new("static text").display_text(), "static text");
  assert_eq!(Message::new(String::from("owned text")).display_text(), "owned text");
  assert_eq!(Message::new(-1_i32).display_text(), "-1");
  assert_eq!(Message::new(-2_i64).display_text(), "-2");
  assert_eq!(Message::new(-3_i8).display_text(), "-3");
  assert_eq!(Message::new(-4_i16).display_text(), "-4");
  assert_eq!(Message::new(-5_i128).display_text(), "-5");
  assert_eq!(Message::new(-6_isize).display_text(), "-6");
  assert_eq!(Message::new(1_u32).display_text(), "1");
  assert_eq!(Message::new(2_u64).display_text(), "2");
  assert_eq!(Message::new(3_u8).display_text(), "3");
  assert_eq!(Message::new(4_u16).display_text(), "4");
  assert_eq!(Message::new(5_u128).display_text(), "5");
  assert_eq!(Message::new(6_usize).display_text(), "6");
  assert_eq!(Message::new(true).display_text(), "true");
  assert_eq!(Message::new(false).display_text(), "false");
}

#[test]
fn display_text_falls_back_to_the_payload_type_name() {
  assert_eq!(Message::new(UniquePayload(7)).display_text(), core::any::type_name::<UniquePayload>());
}
