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

//! Unit tests for typed [`StatusReply`](super::StatusReply).

use alloc::format;
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::pattern::{ErrorMessage, StatusReplyAck};

use super::StatusReply;

#[derive(Debug, PartialEq, Eq)]
struct CustomError(&'static str);

impl fmt::Display for CustomError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl Error for CustomError {}

#[test]
fn success_and_ack_unwrap_value() {
  let reply = StatusReply::success("ok");
  assert!(reply.is_success());
  assert!(!reply.is_error());
  assert_eq!(reply.get_value().ok(), Some(&"ok"));
  assert!(reply.get_error().is_none());
  assert_eq!(format!("{reply:?}"), "Success(\"ok\")");
  assert_eq!(reply.into_result().ok(), Some("ok"));

  let ack = StatusReply::ack();
  assert_eq!(ack.into_result().ok(), Some(StatusReplyAck));
}

#[test]
fn error_message_wraps_text_in_error_message() {
  let reply: StatusReply<()> = StatusReply::error_message("boho");
  assert!(reply.is_error());
  assert!(!reply.is_success());
  assert_eq!(format!("{reply:?}"), "Error(boho)");
  let err = reply.into_result().expect_err("must be error");
  let msg = err.downcast_ref::<ErrorMessage>().expect("must downcast to ErrorMessage");
  assert_eq!(msg.message(), "boho");
  assert_eq!(format!("{err}"), "boho");
}

#[test]
fn custom_error_preserves_concrete_type() {
  let reply: StatusReply<()> = StatusReply::error(CustomError("boho"));
  assert!(reply.is_error());
  let rendered = format!("{reply:?}");
  assert!(rendered.starts_with("Error(") && rendered.contains("CustomError"), "unexpected debug: {rendered}");
  let err = reply.into_result().expect_err("must be error");
  let custom = err.downcast_ref::<CustomError>().expect("must downcast to CustomError");
  assert_eq!(custom, &CustomError("boho"));
}

#[test]
fn from_result_converts_and_keeps_error() {
  let text_err = StatusReply::from_result(Err::<u32, _>(CustomError("boom"))).into_result().expect_err("error");
  assert_eq!(text_err.downcast_ref::<ErrorMessage>().map(ErrorMessage::message), Some("boom"));

  let kept = StatusReply::from_result_keep_error(Err::<u32, _>(CustomError("boom"))).into_result().expect_err("error");
  assert_eq!(kept.downcast_ref::<CustomError>(), Some(&CustomError("boom")));
}
