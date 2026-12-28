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

//! Pure lifecycle rules of a typed `EventSourcedBehavior` incarnation: which phases recover, run or
//! stash, and whether the error of a failing teardown signal handler is caught or propagated.

/// Lifecycle phase of one typed `EventSourcedBehavior` incarnation, without the data of the phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectorLifecycle {
  /// Waiting for a recovery permit (`RequestingRecoveryPermit.scala`).
  RequestingRecoveryPermit,
  /// Waiting for the snapshot (`ReplayingSnapshot.scala`).
  ReplayingSnapshot,
  /// Replaying the events (`ReplayingEvents.scala`).
  ReplayingEvents,
  /// Recovered and handling commands (`Running.scala`, `HandlingCommands`).
  HandlingCommands,
  /// Waiting for the journal to confirm a write (`Running.scala`, `PersistingEvents`).
  PersistingEvents,
  /// Waiting for the snapshot store to confirm a snapshot (`Running.scala`, `StoringSnapshot`).
  StoringSnapshot,
  /// The incarnation has failed or stopped.
  Stopped {
    /// Whether the incarnation had entered `Running` before it ended.
    reached_running: bool,
  },
}

impl EffectorLifecycle {
  /// Returns whether the incarnation is in one of the three recovery phases.
  #[must_use]
  pub const fn is_recovering(self) -> bool {
    matches!(self, Self::RequestingRecoveryPermit | Self::ReplayingSnapshot | Self::ReplayingEvents)
  }

  /// Returns whether the incarnation is in `Running`.
  #[must_use]
  pub const fn is_running(self) -> bool {
    matches!(self, Self::HandlingCommands | Self::PersistingEvents | Self::StoringSnapshot)
  }

  /// Returns whether incoming commands have to wait in the stash.
  #[must_use]
  pub const fn is_busy(self) -> bool {
    self.is_recovering() || matches!(self, Self::PersistingEvents | Self::StoringSnapshot)
  }

  /// Returns whether the incarnation is in `Running` or had entered it before it ended.
  #[must_use]
  pub const fn has_reached_running(self) -> bool {
    match self {
      | Self::Stopped { reached_running } => reached_running,
      | phase => phase.is_running(),
    }
  }

  /// Returns the phase of the incarnation after it failed or stopped. Ending it again changes nothing.
  #[must_use]
  pub const fn ended(self) -> Self {
    Self::Stopped { reached_running: self.has_reached_running() }
  }

  /// Returns whether the error of a failing `PreRestart` or `PostStop` handler is caught and logged
  /// (`true`) or propagated (`false`).
  ///
  /// The recovery phases pass `catchAndLog = true` (`RequestingRecoveryPermit.scala:74`,
  /// `ReplayingSnapshot.scala:93,97`, `ReplayingEvents.scala:127`), and `Running` passes
  /// `catchAndLog = false` (`Running.scala:292,888,997`).
  #[must_use]
  pub const fn catches_teardown_failure(self) -> bool {
    !self.has_reached_running()
  }
}
