// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The poller of a future that `pipe_to_self` sends to its actor.

#[cfg(test)]
#[path = "pipe_poll_state_test.rs"]
mod tests;

use crate::context::PipePollEnd;

/// Where the poller of a piped future stands.
///
/// Pekko's `pipeToSelf` runs its callback on the `parasitic` execution
/// context, and the callback only sends an `AdaptMessage`
/// (`ActorContextImpl.scala:280-283`). A Rust future runs only when it is
/// polled, and a poll re-enters the future, so a wake never polls it: it
/// hands one poll to a later run, and a run polls the future once. These are
/// the poller's transitions, translated from `wakeStep`, `pollStartStep`,
/// `pollEndStep`, `pendingPollEndStep`, `runDropStep` and `stopStep` of
/// `crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PipePollState {
  /// Waiting for a wake.
  Idle,
  /// A run that polls the future has been handed over.
  Scheduled,
  /// A run is polling the future.
  Polling,
  /// The future was woken while it was polled.
  Notified,
  /// The future was ready and its result was sent.
  Done,
}

impl PipePollState {
  /// Returns the state after a wake, and whether the waker hands a run that
  /// polls the future to a later turn.
  ///
  /// Only an idle poller hands a run over, so at most one run is
  /// outstanding. A wake while a run is outstanding changes nothing, a wake
  /// while the future is polled asks for another run when the poll ends, and
  /// a done poller ignores the wake.
  pub const fn on_wake(self) -> (Self, bool) {
    match self {
      | Self::Idle => (Self::Scheduled, true),
      | Self::Polling | Self::Notified => (Self::Notified, false),
      | Self::Scheduled | Self::Done => (self, false),
    }
  }

  /// Returns the state when a run starts, and whether it polls the future.
  ///
  /// Only the run handed over by the poller polls; a done poller is not
  /// polled again.
  pub const fn on_poll_start(self) -> (Self, bool) {
    match self {
      | Self::Scheduled => (Self::Polling, true),
      | _ => (self, false),
    }
  }

  /// Returns the state when the run handed over is dropped without running,
  /// and whether the poller releases the future.
  ///
  /// A run is dropped once nothing can run it, as when the system that would
  /// has terminated. The poller is then done, so that a waker kept outside
  /// does not keep a future no run will poll.
  pub const fn on_run_dropped(self) -> (Self, bool) {
    match self {
      | Self::Scheduled => (Self::Done, true),
      | _ => (self, false),
    }
  }

  /// Returns the state when the system that polls the future stops, and
  /// whether the poller releases the future now.
  ///
  /// The poller is done, so that a later wake hands nothing over and no
  /// future is released on the stack of the code that wakes it. A future
  /// that is not being polled is released now; one that is being polled is
  /// released by its run when the poll ends, which then finds the poller done.
  pub const fn on_system_stop(self) -> (Self, bool) {
    match self {
      | Self::Idle | Self::Scheduled => (Self::Done, true),
      | Self::Polling | Self::Notified | Self::Done => (Self::Done, false),
    }
  }

  /// Returns the state after a poll ended with the future `ready` or not,
  /// and whether the run hands another run to a later turn.
  ///
  /// A ready future is done. A pending future waits for a wake, unless it
  /// was woken while it was polled, which hands another run over so that the
  /// wake is not lost and the run does not poll twice.
  pub const fn on_poll_end(self, ready: bool) -> (Self, bool) {
    if ready {
      (Self::Done, false)
    } else {
      match self {
        | Self::Notified => (Self::Scheduled, true),
        | Self::Polling => (Self::Idle, false),
        | _ => (self, false),
      }
    }
  }

  /// Returns the state after a poll ended with the future pending, and what
  /// the run that polled does next, both from the state the poll ends in.
  ///
  /// A poller that is done when the poll ends was stopped during this
  /// poll, which left the future to this run to release. Deciding it with
  /// the state the end applies to means that no run decides from a state a
  /// later run already moved on: a run that ended waiting never releases
  /// the future of the run after it.
  pub const fn on_pending_poll_end(self) -> (Self, PipePollEnd) {
    match self {
      | Self::Notified => (Self::Scheduled, PipePollEnd::Again),
      | Self::Polling => (Self::Idle, PipePollEnd::Wait),
      | Self::Done => (Self::Done, PipePollEnd::Release),
      | Self::Idle | Self::Scheduled => (self, PipePollEnd::Wait),
    }
  }
}
