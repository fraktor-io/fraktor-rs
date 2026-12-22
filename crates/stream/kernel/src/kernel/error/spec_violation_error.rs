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

//! Reactive Streams specification violation error (`ReactiveStreamsCompliance.scala`).

use alloc::string::String;
use core::fmt;

/// Error raised when a Reactive Streams rule (e.g. rule 3.9 non-positive request) is violated.
use core::error;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecViolationError {
  message: String,
}

impl SpecViolationError {
  /// Creates a new specification violation error.
  #[must_use]
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: message.into() }
  }

  /// Rule 3.9 violation: requested element count must be strictly positive.
  #[must_use]
  pub fn non_positive_request() -> Self {
    Self::new("The number of elements requested must be > 0 (Reactive Streams rule 3.9)")
  }
}

impl fmt::Display for SpecViolationError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl error::Error for SpecViolationError {}
