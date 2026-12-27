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

use super::InvalidStatusTransitionError;

/// The status of a member (`Member.scala:240-251`).
///
/// It has no order. The transitions are not linear, and [`merge_priority`](Self::merge_priority) is not
/// the order of declaration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MemberStatus {
  /// The node asked to join.
  Joining,
  /// The node is a member although the cluster has not converged.
  WeaklyUp,
  /// The node is a full member.
  Up,
  /// The node asked to leave.
  Leaving,
  /// The node leaves, and its singletons and shards have been handed over.
  Exiting,
  /// The node counts as failed.
  Down,
  /// The node is no longer a member.
  Removed,
  /// The whole cluster is about to shut down.
  PreparingForShutdown,
  /// The node waits for the shutdown of the whole cluster.
  ReadyForShutdown,
}

impl MemberStatus {
  /// Whether a member may go from this status to `next` (`Member.scala:301-311`).
  ///
  /// Staying in a status is no transition, so the answer for `next == self` is `false`.
  pub const fn can_become(self, next: Self) -> bool {
    match self {
      | Self::Joining => matches!(next, Self::WeaklyUp | Self::Up | Self::Leaving | Self::Down | Self::Removed),
      | Self::WeaklyUp => matches!(next, Self::Up | Self::Leaving | Self::Down | Self::Removed),
      | Self::Up => matches!(next, Self::Leaving | Self::Down | Self::Removed | Self::PreparingForShutdown),
      | Self::Leaving => matches!(next, Self::Exiting | Self::Down | Self::Removed),
      | Self::Down => matches!(next, Self::Removed),
      | Self::Exiting => matches!(next, Self::Removed | Self::Down),
      | Self::PreparingForShutdown => {
        matches!(next, Self::ReadyForShutdown | Self::Removed | Self::Leaving | Self::Down)
      },
      | Self::ReadyForShutdown => matches!(next, Self::Removed | Self::Leaving | Self::Down),
      | Self::Removed => false,
    }
  }

  /// The status after a change to `next`, which is also allowed when it is the present one
  /// (`Member.scala:94-101`).
  ///
  /// # Errors
  ///
  /// Returns [`InvalidStatusTransitionError`] when a member in this status cannot take the status `next`.
  pub fn change_to(self, next: Self) -> Result<Self, InvalidStatusTransitionError> {
    if self == next || self.can_become(next) {
      Ok(next)
    } else {
      Err(InvalidStatusTransitionError::new(self, next))
    }
  }

  /// How far along the life of a member this status is: a merge keeps the higher one
  /// (`Member.scala:201-228`). No two statuses have the same priority.
  pub const fn merge_priority(self) -> u8 {
    match self {
      | Self::Joining => 0,
      | Self::WeaklyUp => 1,
      | Self::Up => 2,
      | Self::PreparingForShutdown => 3,
      | Self::Leaving => 4,
      | Self::Exiting => 5,
      | Self::Down => 6,
      | Self::ReadyForShutdown => 7,
      | Self::Removed => 8,
    }
  }
}
