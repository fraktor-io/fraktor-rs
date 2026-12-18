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

//! Error and rejection outcomes reported by a snapshot store plugin.

use alloc::boxed::Box;
use core::{error::Error, fmt};

/// Structured error returned by [`crate::snapshot::SnapshotStorePort`] operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotError {
  /// The snapshot store rejected the snapshot operation.
  Rejected(Box<str>),
  /// A storage I/O or backend communication error occurred.
  IoFailure(Box<str>),
  /// Snapshot serialization or deserialization failed inside the plugin boundary.
  Serialization(Box<str>),
  /// The snapshot store backend is unavailable.
  Unavailable(Box<str>),
}

impl SnapshotError {
  /// Returns `true` if this error represents a rejection.
  #[must_use]
  pub const fn is_rejected(&self) -> bool {
    matches!(self, Self::Rejected(_))
  }
}

impl fmt::Display for SnapshotError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Rejected(reason) => write!(f, "snapshot rejected: {reason}"),
      | Self::IoFailure(message) => write!(f, "snapshot I/O failure: {message}"),
      | Self::Serialization(message) => write!(f, "snapshot serialization error: {message}"),
      | Self::Unavailable(message) => write!(f, "snapshot store unavailable: {message}"),
    }
  }
}

impl Error for SnapshotError {}
