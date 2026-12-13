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

//! Lifecycle of a `ConcurrentAsyncCallback` (`GraphStage.scala:1462-1530`).

use super::AsyncInvokeDecision;

/// Where an async callback is in its stage's life.
///
/// Pekko's callback starts `Pending`, queueing every `invoke` until the stage starts
/// (`onStart`). It is then `Initialized` and hands each event to the interpreter. Once the
/// stage stops, the callback is completed: an event is no longer handled, and
/// `invokeWithFeedback` fails with `StreamDetachedException`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AsyncCallbackPhase {
  /// The stage has not started: events wait in order for `onStart`.
  PreStart,
  /// The stage runs: events go to the interpreter as they come.
  Running,
  /// The stage stopped: events are rejected.
  Stopped,
}

impl AsyncCallbackPhase {
  /// Decides what an `invoke` does in this phase (`invokeWithPromise`, `addToWaiting`).
  #[must_use]
  pub const fn on_invoke(self) -> AsyncInvokeDecision {
    match self {
      | Self::PreStart => AsyncInvokeDecision::Queue,
      | Self::Running => AsyncInvokeDecision::Dispatch,
      | Self::Stopped => AsyncInvokeDecision::Reject,
    }
  }

  /// The phase after the stage starts (`onStart`); a stopped callback stays stopped.
  #[must_use]
  pub const fn on_start(self) -> Self {
    match self {
      | Self::PreStart | Self::Running => Self::Running,
      | Self::Stopped => Self::Stopped,
    }
  }

  /// The phase after the stage stops (`onStop`).
  #[must_use]
  pub const fn on_stop(self) -> Self {
    Self::Stopped
  }

  /// Returns whether a queued or dispatched event may still run its handler.
  #[must_use]
  pub const fn runs_handler(self) -> bool {
    matches!(self, Self::Running)
  }
}
