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

//! The state of the parent of `/`.

use super::BubbleWalkerAction;
use crate::dispatch::mailbox::ClosedSystemMessageKind;

#[cfg(test)]
#[path = "bubble_walker_state_test.rs"]
mod tests;

/// What the parent of `/`, the bubble walker, has heard about the end of `/`.
///
/// Mirrors `causeOfTermination` of Pekko's
/// `theOneWhoWalksTheBubblesOfSpaceTime` (`ActorRefProvider.scala:455-494`): a
/// promise that nobody has kept yet, that `/` has kept with its end, or that a
/// failure of `/` has broken. It follows `receive` in
/// `crates/actor/bundle/specs/bubble_walker.qnt`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum BubbleWalkerState {
  /// `/` has neither ended nor failed (`isWalking`).
  Walking,
  /// `/` has ended without a failure, so the system terminates.
  Ended,
  /// `/` has failed. The termination of the system never completes.
  Failed,
}

impl BubbleWalkerState {
  /// Takes a system message of `kind`, and returns the next state with what to
  /// do about the message.
  ///
  /// The first end or failure of `/` decides, and the walker ignores what
  /// comes afterwards (`ActorRefProvider.scala:483-493`).
  #[must_use]
  pub const fn receive(self, kind: ClosedSystemMessageKind) -> (Self, BubbleWalkerAction) {
    match self {
      | Self::Ended | Self::Failed => (self, BubbleWalkerAction::Ignore),
      | Self::Walking => match kind {
        | ClosedSystemMessageKind::Failed => (Self::Failed, BubbleWalkerAction::StopRoot),
        | ClosedSystemMessageKind::DeathWatchNotification => (Self::Ended, BubbleWalkerAction::CompleteTermination),
        | ClosedSystemMessageKind::Supervise => (self, BubbleWalkerAction::Ignore),
        | ClosedSystemMessageKind::Create
        | ClosedSystemMessageKind::Suspend
        | ClosedSystemMessageKind::Resume
        | ClosedSystemMessageKind::Recreate
        | ClosedSystemMessageKind::Terminate
        | ClosedSystemMessageKind::Watch
        | ClosedSystemMessageKind::Unwatch => (self, BubbleWalkerAction::ReportUnexpected),
      },
    }
  }

  /// Returns whether `/` has neither ended nor failed.
  #[must_use]
  pub const fn is_walking(self) -> bool {
    matches!(self, Self::Walking)
  }
}
