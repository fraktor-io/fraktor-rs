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

//! Whether a resolution goes on.

use super::{ResolutionCursor, SearchPlan};

#[cfg(test)]
#[path = "resolution_state_test.rs"]
mod tests;

/// What a resolution does after its latest attempt.
///
/// Mirrors the behavior of `AsyncDnsResolver.DnsResolutionActor`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolutionState {
  /// The attempt that the cursor names is under way.
  Resolving(ResolutionCursor),
  /// The latest answer is the result, also when it is empty.
  Resolved,
  /// Every name server failed.
  Failed,
}

impl ResolutionState {
  /// Starts to ask the first of `servers` name servers for the first name of `plan`, or fails when there is
  /// no name server.
  #[must_use]
  pub const fn start(plan: SearchPlan, servers: usize) -> Self {
    if servers == 0 {
      Self::Failed
    } else {
      Self::Resolving(ResolutionCursor::first(plan, servers - 1))
    }
  }

  /// Returns the state after an attempt got an answer, which `is_empty` when it has no records.
  ///
  /// A resolution that has ended stays as it is.
  #[must_use]
  pub const fn after_answer(self, is_empty: bool) -> Self {
    match self {
      | Self::Resolving(cursor) => cursor.after_answer(is_empty),
      | Self::Resolved => Self::Resolved,
      | Self::Failed => Self::Failed,
    }
  }

  /// Returns the state after an attempt failed or timed out.
  ///
  /// A resolution that has ended stays as it is.
  #[must_use]
  pub const fn after_failure(self) -> Self {
    match self {
      | Self::Resolving(cursor) => cursor.after_failure(),
      | Self::Resolved => Self::Resolved,
      | Self::Failed => Self::Failed,
    }
  }
}
