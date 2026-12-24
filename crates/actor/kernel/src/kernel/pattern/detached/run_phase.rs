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

//! What a wake, a poll and the end of a detached future do to each other.

#[cfg(test)]
#[path = "run_phase_test.rs"]
mod tests;

/// Where the work of a detached future stands between its polls.
///
/// Whoever completes a step of a Scala `Future` hands the next step to its execution
/// context. A Rust future goes on only when it is polled, so a wake hands a poll over,
/// and no second one while that poll is on its way. A poll takes the work out, and a
/// wake that comes meanwhile asks for another poll after it.
///
/// Mirrors the steps of `crates/actor/bundle/specs/detached_future.qnt`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RunPhase {
  /// Nothing to do until a wake.
  Waiting,
  /// A poll is on its way, and further wakes add none.
  Scheduled,
  /// A poll runs.
  Polling,
  /// A poll runs, and a wake asked for another one meanwhile.
  Woken,
  /// The work has ended.
  Ended,
}

impl RunPhase {
  /// A wake. Returns whether it hands a poll over, which only a wake of waiting work
  /// does.
  #[must_use]
  pub(super) const fn on_wake(self) -> (Self, bool) {
    match self {
      | Self::Waiting => (Self::Scheduled, true),
      | Self::Polling | Self::Woken => (Self::Woken, false),
      | Self::Scheduled | Self::Ended => (self, false),
    }
  }

  /// The poll that was handed over begins. Returns whether it polls, because the work
  /// may have ended meanwhile.
  #[must_use]
  pub(super) const fn on_poll_begins(self) -> (Self, bool) {
    match self {
      | Self::Scheduled => (Self::Polling, true),
      | _ => (self, false),
    }
  }

  /// A poll leaves the work pending. Returns what follows.
  #[must_use]
  pub(super) const fn on_poll_pends(self) -> (Self, PollEnd) {
    match self {
      | Self::Woken => (Self::Scheduled, PollEnd::Again),
      | Self::Polling => (Self::Waiting, PollEnd::Wait),
      | Self::Ended => (Self::Ended, PollEnd::Release),
      | Self::Waiting | Self::Scheduled => (self, PollEnd::Wait),
    }
  }

  /// The executor drops the poll that was handed over, and a later wake hands over
  /// another one.
  #[must_use]
  pub(super) const fn on_turn_lost(self) -> Self {
    match self {
      | Self::Scheduled => Self::Waiting,
      | _ => self,
    }
  }

  /// The work ends without a poll, because its dispatcher refuses it or its system goes.
  /// Returns whether the work is let go now. A poll that runs has the work, and lets it
  /// go at its own end.
  #[must_use]
  pub(super) const fn on_release(self) -> (Self, bool) {
    match self {
      | Self::Waiting | Self::Scheduled => (Self::Ended, true),
      | Self::Polling | Self::Woken | Self::Ended => (Self::Ended, false),
    }
  }
}

/// What the one that polled a detached future does after a poll that left it pending.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PollEnd {
  /// A wake came during the poll: hand the next poll over.
  Again,
  /// Nothing, until a wake.
  Wait,
  /// The work ended during the poll: let it go.
  Release,
}
