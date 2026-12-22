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

//! IO failure reported by a port implementation.

use alloc::string::String;
use core::{error::Error, fmt};

use crate::IoErrorKind;

/// A failure of an IO port, with the operating system's message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortIoError {
  kind: IoErrorKind,
  message: String,
}

impl PortIoError {
  /// Creates an error of `kind` with `message`.
  #[must_use]
  pub fn new(kind: IoErrorKind, message: impl Into<String>) -> Self {
    Self { kind, message: message.into() }
  }

  /// Returns the class of the failure.
  #[must_use]
  pub const fn kind(&self) -> IoErrorKind {
    self.kind
  }

  /// Returns the message.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for PortIoError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for PortIoError {}
