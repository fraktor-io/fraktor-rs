// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The error a test can raise.

use std::{error, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::NoStackTrace;

/// A predefined failure that a test can raise, with `panic_any`, or log as a
/// cause.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.TestException`, a
/// `RuntimeException` without a stack trace. An actor that fails with
/// [`ActorError::no_stack_trace`](fraktor_actor_kernel::kernel::actor::supervision::ActorError::no_stack_trace)
/// of it is logged without one. With `panic_any` or the `?` operator it has the
/// stack trace of every other error, because Rust cannot tell there that the type
/// is a [`NoStackTrace`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TestError {
  message: String,
}

impl TestError {
  /// Creates the error with `message`.
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: message.into() }
  }

  /// Returns the message of the error.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl error::Error for TestError {}

/// `TestException.scala:21`.
impl NoStackTrace for TestError {}
