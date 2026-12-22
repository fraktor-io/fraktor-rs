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

//! `java.lang.IllegalArgumentException` as Scala's `require` raises it.

use alloc::{format, string::String};
use core::{error::Error, fmt};

/// A precondition of a stage did not hold (`require(condition, message)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IllegalArgumentError {
  message: String,
}

impl IllegalArgumentError {
  /// The error with `message` (`new IllegalArgumentException(message)`).
  #[must_use]
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: message.into() }
  }

  /// The error of a failed `require(condition, message)`: `requirement failed: {message}`.
  #[must_use]
  pub fn requirement_failed(message: &str) -> Self {
    Self { message: format!("requirement failed: {message}") }
  }
}

impl fmt::Display for IllegalArgumentError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for IllegalArgumentError {}
