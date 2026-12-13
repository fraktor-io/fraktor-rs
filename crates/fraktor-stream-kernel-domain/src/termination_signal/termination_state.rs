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

//! The first-wins result of a termination signal (`KillSwitch.scala:167-198,216-233`).

use super::{ListenerRegistration, SignalKind};

/// Whether a kill switch has been triggered, and how.
///
/// Pekko sets the result with `compareAndSet(None, Some(result))` on an
/// `AtomicReference` (`TerminationSignal`) or `tryComplete` on a `Promise`
/// (`UniqueKillSwitch`): the first `shutdown` or `abort` wins and every later one
/// changes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminationState {
  /// Neither `shutdown` nor `abort` has been called.
  Open,
  /// The switch was triggered with this kind; it never changes again.
  Signaled(SignalKind),
}

impl TerminationState {
  /// Creates a state that has not been triggered.
  #[must_use]
  pub const fn new() -> Self {
    Self::Open
  }

  /// Applies a `shutdown` or `abort` and returns the next state and whether it set the
  /// result; only the first call sets it (`tryComplete`, `KillSwitch.scala:177-181`).
  #[must_use]
  pub const fn try_complete(self, kind: SignalKind) -> (Self, bool) {
    match self {
      | Self::Open => (Self::Signaled(kind), true),
      | Self::Signaled(_) => (self, false),
    }
  }

  /// Decides what happens to a listener created now (`createListener`,
  /// `KillSwitch.scala:183-193`): it is kept while no result is set, and otherwise it
  /// receives the result at once.
  #[must_use]
  pub const fn register(self) -> ListenerRegistration {
    match self {
      | Self::Open => ListenerRegistration::Registered,
      | Self::Signaled(kind) => ListenerRegistration::Immediate(kind),
    }
  }

  /// Returns the kind the switch was triggered with, if any.
  #[must_use]
  pub const fn signal(self) -> Option<SignalKind> {
    match self {
      | Self::Open => None,
      | Self::Signaled(kind) => Some(kind),
    }
  }
}

impl Default for TerminationState {
  fn default() -> Self {
    Self::new()
  }
}
