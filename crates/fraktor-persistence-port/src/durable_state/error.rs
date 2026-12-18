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

//! Error, CAS revision conflict, and rejection outcomes for durable state stores.

use alloc::boxed::Box;
use core::{error::Error, fmt};

/// Structured error returned by [`crate::durable_state::DurableStateStorePort`] operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DurableStateError {
  /// Optimistic compare-and-swap failed because the stored revision did not match expectations.
  RevisionConflict {
    /// Expected revision number required for the write or delete.
    expected: u64,
    /// Actual revision number supplied or observed in storage.
    actual: u64,
  },
  /// The durable state store rejected the operation without failing the underlying store.
  Rejected(Box<str>),
  /// A storage I/O or backend communication error occurred.
  IoFailure(Box<str>),
  /// State serialization or deserialization failed inside the plugin boundary.
  Serialization(Box<str>),
  /// The durable state store backend is unavailable.
  Unavailable(Box<str>),
}

impl DurableStateError {
  /// Returns `true` if this error represents an optimistic CAS revision conflict.
  #[must_use]
  pub const fn is_revision_conflict(&self) -> bool {
    matches!(self, Self::RevisionConflict { .. })
  }
}

impl fmt::Display for DurableStateError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::RevisionConflict { expected, actual } => {
        write!(f, "durable state revision conflict: expected {expected}, actual {actual}")
      },
      | Self::Rejected(reason) => write!(f, "durable state rejected: {reason}"),
      | Self::IoFailure(message) => write!(f, "durable state I/O failure: {message}"),
      | Self::Serialization(message) => write!(f, "durable state serialization error: {message}"),
      | Self::Unavailable(message) => write!(f, "durable state store unavailable: {message}"),
    }
  }
}

impl Error for DurableStateError {}
