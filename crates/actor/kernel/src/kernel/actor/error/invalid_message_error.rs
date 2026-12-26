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

//! The error a reference raises when it is asked to send an invalid message.

use alloc::string::String;
use alloc::vec::Vec;
use core::error;
use core::fmt;

use crate::kernel::actor::supervision::{StackTraceElement, Throwable};

/// The error a reference raises when it is asked to send an invalid message.
///
/// Mirrors `org.apache.pekko.actor.InvalidMessageException`
/// (`actor/src/main/scala/org/apache/pekko/actor/Actor.scala:275`). Pekko
/// throws it from `tell` before delivery, and the only invalid message is
/// `null`. A Rust message cannot be null, so the port reaches this error
/// through the `None` a caller passes where Pekko receives `null`, and
/// returns it so a caller can react to it without unwinding.
#[derive(Clone, PartialEq, Eq)]
pub struct InvalidMessageError {
  message: String,
  /// The frames of the sender, when the failure came from another system.
  stack_trace: Vec<StackTraceElement>,
}

impl InvalidMessageError {
  /// Creates the error with `message`.
  ///
  /// Pekko keeps this constructor `private[pekko]` (`Actor.scala:275`), and
  /// remoting calls it by reflection for a failure that arrives
  /// (`ThrowableSupport.scala:91-98`).
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: message.into(), stack_trace: Vec::new() }
  }

  /// Creates the error for a null message.
  ///
  /// Mirrors the `InvalidMessageException("[null] is not an allowed
  /// message")` of the typed adapters' `tell`
  /// (`ActorRefAdapter.scala:36`, `ActorSystemAdapter.scala:71`).
  pub fn null_message() -> Self {
    Self { message: String::from("[null] is not an allowed message"), stack_trace: Vec::new() }
  }

  /// Returns the message of the error.
  ///
  /// Mirrors `InvalidMessageException.message`.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for InvalidMessageError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl fmt::Debug for InvalidMessageError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("InvalidMessageError").field(&self.message).finish()
  }
}

impl error::Error for InvalidMessageError {}

impl Throwable for InvalidMessageError {
  fn stack_trace(&self) -> &[StackTraceElement] {
    &self.stack_trace
  }

  fn set_stack_trace(&mut self, stack_trace: Vec<StackTraceElement>) {
    self.stack_trace = stack_trace;
  }
}
