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

//! Pure tail of the queue behind a suspended `Emitting` handler (`GraphStage.scala:1278-1340`).

use super::AddedFollowUps;

/// Where `followUpsTail` of the head of an emit queue points to.
///
/// Emissions that a callback adds come in as a chain, but only the first of them becomes the tail
/// (`addFollowUp`, `GraphStage.scala:1314-1321`). The next one that is added replaces what hangs behind
/// the tail, and is lost if the tail has left the queue before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FollowUpsTail {
  /// The tail is in the queue.
  Queued {
    /// How many emissions hang behind it.
    behind: usize,
  },
  /// The tail was emitted before the emissions that hung behind it.
  Gone,
}

impl FollowUpsTail {
  /// The tail of an emission that nothing hangs behind.
  #[must_use]
  pub const fn new() -> Self {
    Self::Queued { behind: 0 }
  }

  /// Adds a chain of `added` emissions to a head with `waiting` emissions behind it
  /// (`addFollowUp`, `GraphStage.scala:1314-1321`).
  #[must_use]
  pub const fn add(self, waiting: usize, added: usize) -> AddedFollowUps {
    let joined = Self::Queued { behind: added.saturating_sub(1) };
    if waiting == 0 {
      return AddedFollowUps { kept: 0, joins: true, tail: joined };
    }
    match self {
      | Self::Queued { behind } => AddedFollowUps { kept: waiting.saturating_sub(behind), joins: true, tail: joined },
      | Self::Gone => AddedFollowUps { kept: waiting, joins: false, tail: Self::Gone },
    }
  }

  /// Hands the tail on to the first of the `waiting` emissions behind a head that leaves the queue
  /// (`dequeue`, `GraphStage.scala:1336-1340`).
  #[must_use]
  pub const fn dequeue(self, waiting: usize) -> Self {
    match self {
      | Self::Queued { behind } if behind < waiting => self,
      | _ => Self::Gone,
    }
  }
}

impl Default for FollowUpsTail {
  fn default() -> Self {
    Self::new()
  }
}
