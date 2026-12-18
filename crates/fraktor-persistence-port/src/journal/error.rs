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

//! Error and rejection outcomes reported by a journal plugin.

use alloc::boxed::Box;
use core::{error::Error, fmt};

/// Structured error returned by [`crate::journal::JournalPort`] operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournalError {
  /// The journal rejected a write batch without failing the underlying store.
  Rejected(Box<str>),
  /// A storage I/O or backend communication error occurred.
  IoFailure(Box<str>),
  /// A write or replay violated monotonic sequence number constraints.
  InvalidSequence {
    /// Minimum sequence number expected by the journal.
    expected_min: u64,
    /// Sequence number actually supplied.
    actual: u64,
  },
  /// Payload serialization or deserialization failed inside the plugin boundary.
  Serialization(Box<str>),
  /// The journal backend is unavailable.
  Unavailable(Box<str>),
}

impl JournalError {
  /// Returns `true` if this error represents a per-batch write rejection.
  #[must_use]
  pub const fn is_rejected(&self) -> bool {
    matches!(self, Self::Rejected(_))
  }
}

impl fmt::Display for JournalError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Rejected(reason) => write!(f, "journal write rejected: {reason}"),
      | Self::IoFailure(message) => write!(f, "journal I/O failure: {message}"),
      | Self::InvalidSequence { expected_min, actual } => {
        write!(f, "invalid journal sequence number: expected >= {expected_min}, got {actual}")
      },
      | Self::Serialization(message) => write!(f, "journal serialization error: {message}"),
      | Self::Unavailable(message) => write!(f, "journal unavailable: {message}"),
    }
  }
}

impl Error for JournalError {}
