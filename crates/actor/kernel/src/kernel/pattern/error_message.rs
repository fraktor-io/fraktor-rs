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

//! Errors created from the text of a failed classic status reply.

use alloc::string::String;
use core::error::Error;
use core::fmt;

use crate::kernel::actor::supervision::NoStackTrace;

/// The concrete error carried by a text-based `StatusReply`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ErrorMessage(pub(super) String);

impl ErrorMessage {
  /// Creates an error carrying `message`.
  pub fn new(message: impl Into<String>) -> Self {
    Self(message.into())
  }

  /// Returns the error message text.
  pub fn message(&self) -> &str {
    &self.0
  }
}

impl fmt::Display for ErrorMessage {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.0)
  }
}

impl Error for ErrorMessage {}

/// Mirrors `ErrorMessage(..) extends RuntimeException(..) with NoStackTrace` (`StatusReply.scala:182-184`).
impl NoStackTrace for ErrorMessage {}
