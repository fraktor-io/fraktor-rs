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

//! Recovery configuration of a persistent actor (`PersistentActor.scala:43-114`).

use super::SnapshotSelectionCriteria;

/// Chooses the snapshot that recovery starts from and bounds the events it replays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recovery {
  /// Recovers from the latest snapshot and replays every later event.
  Default,
  /// Skips recovery: selects no snapshot and replays no event.
  None,
  /// Recovers from a snapshot matching `from_snapshot`, replays events up to
  /// `to_sequence_nr` (inclusive), and replays at most `replay_max` events.
  Custom {
    /// Criteria for the snapshot that recovery starts from.
    from_snapshot: SnapshotSelectionCriteria,
    /// Inclusive upper bound of replayed sequence numbers.
    to_sequence_nr: u64,
    /// Maximum number of replayed events.
    replay_max: u64,
  },
}

impl Recovery {
  /// Returns the criteria for the snapshot that recovery starts from.
  #[must_use]
  pub const fn from_snapshot(self) -> SnapshotSelectionCriteria {
    match self {
      | Self::Default => SnapshotSelectionCriteria::LATEST,
      | Self::None => SnapshotSelectionCriteria::NONE,
      | Self::Custom { from_snapshot, .. } => from_snapshot,
    }
  }

  /// Returns the inclusive upper bound of replayed sequence numbers.
  #[must_use]
  pub const fn to_sequence_nr(self) -> u64 {
    match self {
      | Self::Default => u64::MAX,
      | Self::None => 0,
      | Self::Custom { to_sequence_nr, .. } => to_sequence_nr,
    }
  }

  /// Returns the maximum number of replayed events.
  #[must_use]
  pub const fn replay_max(self) -> u64 {
    match self {
      | Self::Default | Self::None => u64::MAX,
      | Self::Custom { replay_max, .. } => replay_max,
    }
  }

  /// Returns the snapshot criteria that the snapshot store loads with: `from_snapshot`
  /// limited to `to_sequence_nr` (`SnapshotStore.scala:55`).
  #[must_use]
  pub const fn snapshot_criteria(self) -> SnapshotSelectionCriteria {
    self.from_snapshot().limit(self.to_sequence_nr())
  }
}
