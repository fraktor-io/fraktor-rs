// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Error values for actor-backed `PersistenceTestKit` and `SnapshotTestKit`
//! (`ProcessingPolicy.scala:159-211`).

use std::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

/// Error produced by [`crate::kit::PersistenceTestKit`], [`crate::kit::SnapshotTestKit`], and
/// injected storage processing policies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TestKitError {
  /// Default emulated storage failure (`ExpectedFailure`, `ProcessingPolicy.scala:168-174`).
  ExpectedFailure,
  /// Default emulated journal rejection (`ExpectedRejection`, `ProcessingPolicy.scala:159-166`).
  ExpectedRejection,
  /// Caller-supplied failure or rejection message.
  Custom(String),
  /// Required testkit plugin was not configured on the actor system.
  PluginNotConfigured {
    /// Plugin configuration path that could not be resolved.
    plugin_id: String,
    /// Underlying error detail.
    reason: String,
  },
  /// Payload serialization or deserialization failed inside the testkit.
  Serialization(String),
  /// Actor-system extension lookup failed.
  Extension(String),
}

impl TestKitError {
  /// Creates a caller-defined error message.
  #[must_use]
  pub fn custom(message: impl Into<String>) -> Self {
    Self::Custom(message.into())
  }
}

impl Display for TestKitError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::ExpectedFailure => f.write_str("ExpectedFailure"),
      | Self::ExpectedRejection => f.write_str("ExpectedRejection"),
      | Self::Custom(message) => f.write_str(message),
      | Self::PluginNotConfigured { plugin_id, reason } => {
        write!(f, "The test persistence plugin [{plugin_id}] is not configured: {reason}")
      },
      | Self::Serialization(message) => write!(f, "testkit serialization error: {message}"),
      | Self::Extension(message) => write!(f, "testkit extension error: {message}"),
    }
  }
}

impl Error for TestKitError {}
