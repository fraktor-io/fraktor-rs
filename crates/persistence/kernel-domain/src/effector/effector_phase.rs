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

//! Phase state machine of a persistence effector.

use super::{CommandDecision, EffectorEvent, StashOverflowStrategy};

/// Phase of a persistence effector: `Recovering -> Ready -> Persisting -> Ready`, and
/// `Stopping -> Stopped` once a stop request has no recovery or write left to wait for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectorPhase {
  /// Replaying the snapshot and events.
  Recovering {
    /// Whether a stop was requested; the effector stops when recovery completes.
    stop_requested: bool,
  },
  /// Handling commands.
  Ready,
  /// Waiting for the store to confirm a write.
  Persisting {
    /// Whether a stop was requested; the effector stops when the write completes.
    stop_requested: bool,
  },
  /// Stopping with no recovery or write in flight.
  Stopping,
  /// Terminated; accepts no event.
  Stopped,
}

impl EffectorPhase {
  /// Phase of a newly started effector.
  pub const INITIAL: Self = Self::Recovering { stop_requested: false };

  /// Returns the phase after `event`, or `None` when `event` is illegal in this phase.
  #[must_use]
  pub const fn on_event(self, event: EffectorEvent) -> Option<Self> {
    match (self, event) {
      | (Self::Recovering { stop_requested }, EffectorEvent::RecoveryCompleted)
      | (Self::Persisting { stop_requested }, EffectorEvent::PersistCompleted) => {
        Some(if stop_requested { Self::Stopping } else { Self::Ready })
      },
      | (Self::Ready, EffectorEvent::PersistStarted) => Some(Self::Persisting { stop_requested: false }),
      | (Self::Recovering { .. }, EffectorEvent::StopRequested) => Some(Self::Recovering { stop_requested: true }),
      | (Self::Persisting { .. }, EffectorEvent::StopRequested) => Some(Self::Persisting { stop_requested: true }),
      | (Self::Ready | Self::Stopping, EffectorEvent::StopRequested) => Some(Self::Stopping),
      | (Self::Stopping, EffectorEvent::Terminated) => Some(Self::Stopped),
      | _ => None,
    }
  }

  /// Decides what happens to a command arriving while `stashed` commands occupy a stash of
  /// `stash_capacity` commands.
  #[must_use]
  pub const fn on_command(self, stashed: u64, stash_capacity: u64) -> CommandDecision {
    match self {
      | Self::Ready => CommandDecision::Handle,
      | Self::Recovering { stop_requested: false } | Self::Persisting { stop_requested: false } => {
        if stashed < stash_capacity {
          CommandDecision::Stash
        } else {
          CommandDecision::Overflow
        }
      },
      | _ => CommandDecision::Discard,
    }
  }

  /// Decides what happens to an incoming command when any waiting stash backlog must be drained
  /// in FIFO order before newly arriving commands are handled (`Eventsourced.scala:280-313`).
  ///
  /// `stash_capacity` of `None` represents an unbounded stash (`Stash.scala:148-186`), which never
  /// overflows. `Some(capacity)` stashes strictly below `capacity` and overflows at or above it.
  #[must_use]
  pub const fn on_command_with_backlog(self, stashed: u64, stash_capacity: Option<u64>) -> CommandDecision {
    match self {
      | Self::Ready => {
        if stashed == 0 {
          CommandDecision::Handle
        } else {
          match stash_capacity {
            | None => CommandDecision::Stash,
            | Some(capacity) => {
              if stashed < capacity {
                CommandDecision::Stash
              } else {
                CommandDecision::Overflow
              }
            },
          }
        }
      },
      | Self::Recovering { stop_requested: false } | Self::Persisting { stop_requested: false } => match stash_capacity
      {
        | None => CommandDecision::Stash,
        | Some(capacity) => {
          if stashed < capacity {
            CommandDecision::Stash
          } else {
            CommandDecision::Overflow
          }
        },
      },
      | _ => CommandDecision::Discard,
    }
  }

  /// Returns the phase after a stash overflow under `strategy`
  /// (`Eventsourced.scala:222-235`, `persistence/src/main/resources/reference.conf:20-23`).
  #[must_use]
  pub const fn on_stash_overflow(self, strategy: StashOverflowStrategy) -> Self {
    if strategy.stops_actor() {
      Self::Stopped
    } else {
      self
    }
  }

  /// Interprets a classic `stash-capacity` integer setting (`<= 0` means unbounded `None`,
  /// `> 0` bounds the stash to that many commands, `Stash.scala:148-186`).
  #[must_use]
  pub const fn classic_stash_capacity(limit: i64) -> Option<u64> {
    if limit <= 0 {
      None
    } else {
      Some(limit as u64)
    }
  }
}
