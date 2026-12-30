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

//! The failure of a request to the host.

use alloc::string::String;
use core::error;
use core::fmt;

use super::{IoErrorKind, IoPhase};

#[cfg(test)]
#[path = "io_error_test.rs"]
mod tests;

/// The failure of a request to the host.
///
/// The kernel decides by the [`kind`](Self::kind) and the [`phase`](Self::phase). The code and the
/// description of the operating system are for people.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IoError {
  kind: IoErrorKind,
  phase: IoPhase,
  os_code: Option<i32>,
  description: Option<String>,
}

impl IoError {
  /// A failure of `kind` while the host did `phase`.
  #[must_use]
  pub const fn new(kind: IoErrorKind, phase: IoPhase) -> Self {
    Self { kind, phase, os_code: None, description: None }
  }

  /// Adds the error code of the operating system.
  #[must_use]
  pub const fn with_os_code(mut self, code: i32) -> Self {
    self.os_code = Some(code);
    self
  }

  /// Adds the description of the operating system.
  #[must_use]
  pub fn with_description(mut self, description: impl Into<String>) -> Self {
    self.description = Some(description.into());
    self
  }

  /// What kind of failure this is.
  #[must_use]
  pub const fn kind(&self) -> IoErrorKind {
    self.kind
  }

  /// What the host was doing.
  #[must_use]
  pub const fn phase(&self) -> IoPhase {
    self.phase
  }

  /// The error code of the operating system.
  #[must_use]
  pub const fn os_code(&self) -> Option<i32> {
    self.os_code
  }

  /// The description of the operating system.
  #[must_use]
  pub fn description(&self) -> Option<&str> {
    self.description.as_deref()
  }
}

impl fmt::Display for IoError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{} failed: {}", self.phase, self.kind)?;
    if let Some(description) = &self.description {
      write!(formatter, ": {description}")?;
    }
    if let Some(code) = self.os_code {
      write!(formatter, " (os error {code})")?;
    }
    Ok(())
  }
}

impl error::Error for IoError {}
