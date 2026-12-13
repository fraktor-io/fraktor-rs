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

use super::system_lifecycle::TerminationOrder;

/// How the system guardian goes down when its branch stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SystemDown {
  /// A failure or stop of `/system` or the root: the system branch stops
  /// first, before `/user`.
  First,
  /// The ordinary end: the system branch stops once the termination hooks
  /// have finished, as Pekko's `SystemGuardian` stops itself after
  /// `stopWhenAllTerminationHooksDone`.
  AfterHooks,
}

/// One stage of the ordinary end of the system.
///
/// Pekko ends a system through ordinary actor termination: `/user` stops,
/// `/system` is told and waits for its termination hooks, and the root
/// stops last (`ActorRefProvider.scala:322-380`). Each stage here is one of
/// those steps: it starts with an action, is complete when its condition
/// holds, and ends with an action.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EndStage {
  /// Everything below `/user` stops.
  UserBranch,
  /// The notices `/user`'s branch queued are delivered.
  UserNotices,
  /// The system guardian waits for its termination hooks.
  Hooks,
  /// Everything below `/system` stops.
  SystemBranch(SystemDown),
  /// The notices `/system`'s branch queued are delivered.
  SystemNotices(SystemDown),
  /// What is left below the root stops.
  RootBranch,
  /// The system closes.
  Finish,
}

impl EndStage {
  /// Returns the stage the end begins with when it starts while the system
  /// guardian is still active.
  pub(super) const fn first(order: TerminationOrder) -> Self {
    match order {
      | TerminationOrder::UserFirst => Self::UserBranch,
      | TerminationOrder::SystemFirst => Self::SystemBranch(SystemDown::First),
    }
  }

  /// Returns the stage after this one, or `None` once the system has closed.
  pub(super) const fn next(self, order: TerminationOrder) -> Option<Self> {
    match self {
      | Self::UserBranch => Some(Self::UserNotices),
      | Self::UserNotices => match order {
        | TerminationOrder::UserFirst => Some(Self::Hooks),
        | TerminationOrder::SystemFirst => Some(Self::RootBranch),
      },
      | Self::Hooks => Some(Self::SystemBranch(SystemDown::AfterHooks)),
      | Self::SystemBranch(down) => Some(Self::SystemNotices(down)),
      | Self::SystemNotices(SystemDown::First) => Some(Self::UserBranch),
      | Self::SystemNotices(SystemDown::AfterHooks) => Some(Self::RootBranch),
      | Self::RootBranch => Some(Self::Finish),
      | Self::Finish => None,
    }
  }
}
