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

//! Callback-reentrancy safety judgment for watch/unwatch commands arriving while
//! `RemoteWatcher` is publishing `AddressTerminated` (`RemoteWatcher.scala:152-161,195-207`).

/// Handling decision for an incoming watch/unwatch command relative to
/// `AddressTerminated` publication and watcher lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReentrancyDecision {
  /// Apply the watch/unwatch mutation immediately.
  ApplyImmediately,
  /// Defer the command until the in-progress `AddressTerminated` publication completes.
  DeferDuringPublication,
  /// Reject the command because `RemoteWatcher` has stopped.
  RejectStopped,
}

impl ReentrancyDecision {
  /// Evaluates how to handle an incoming watch/unwatch command.
  ///
  /// Stopped watchers reject all commands. Active watchers defer commands arriving
  /// reentrantly during `AddressTerminated` publication so publication remains serialized.
  #[must_use]
  pub const fn evaluate(watcher_stopped: bool, publishing_address_terminated: bool) -> Self {
    if watcher_stopped {
      Self::RejectStopped
    } else if publishing_address_terminated {
      Self::DeferDuringPublication
    } else {
      Self::ApplyImmediately
    }
  }

  /// Returns `true` iff the command may mutate watched state immediately.
  #[must_use]
  pub const fn applies_immediately(&self) -> bool {
    matches!(self, Self::ApplyImmediately)
  }

  /// Returns `true` iff the command must be queued until publication finishes.
  #[must_use]
  pub const fn is_deferred(&self) -> bool {
    matches!(self, Self::DeferDuringPublication)
  }
}
