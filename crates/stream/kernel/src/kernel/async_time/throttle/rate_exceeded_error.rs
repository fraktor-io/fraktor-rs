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

//! Error of an enforcing throttle (`RateExceededException`, `ThrottleMode.scala:47-50`).

use alloc::string::String;
use core::{error::Error, fmt};

/// Signals that an element arrived faster than an enforcing throttle allows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateExceededError {
  message: String,
}

impl RateExceededError {
  /// Creates the error with `message`.
  #[must_use]
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: message.into() }
  }

  /// Returns the message of the error.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for RateExceededError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for RateExceededError {}
