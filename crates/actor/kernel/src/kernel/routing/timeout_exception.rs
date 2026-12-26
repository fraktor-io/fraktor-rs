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

use alloc::{string::String, vec::Vec};
use core::{error::Error, fmt};

use crate::kernel::actor::supervision::{StackTraceElement, Throwable};

/// Failure returned immediately when a scatter-gather router has no routees.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimeoutException {
  message: String,
  /// The frames of the sender, when the failure came from another system.
  stack_trace: Vec<StackTraceElement>,
}

impl TimeoutException {
  /// Creates the error with `message`.
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: message.into(), stack_trace: Vec::new() }
  }

  /// Returns the detail of the timeout.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for TimeoutException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl Error for TimeoutException {}

impl Throwable for TimeoutException {
  fn stack_trace(&self) -> &[StackTraceElement] {
    &self.stack_trace
  }

  fn set_stack_trace(&mut self, stack_trace: Vec<StackTraceElement>) {
    self.stack_trace = stack_trace;
  }
}
