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

//! Snapshot and event retention of event-sourced behaviors
//! (`RetentionCriteriaImpl.scala:26-45`, `Running.scala:920-935`).

/// Decides when to save snapshots and which events to delete afterwards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionCriteria {
  /// Saves no snapshot automatically and deletes nothing.
  Disabled,
  /// Saves a snapshot every `number_of_events` events and keeps `keep_n_snapshots` batches.
  SnapshotEvery {
    /// Number of events between two automatic snapshots.
    number_of_events: u64,
    /// Number of snapshot batches kept when older ones are deleted.
    keep_n_snapshots: u64,
    /// Whether events older than the kept batches are deleted after a snapshot.
    delete_events_on_snapshot: bool,
  },
}

impl RetentionCriteria {
  /// Saves a snapshot every `number_of_events` events, keeping `keep_n_snapshots` batches.
  ///
  /// Returns `None` when either count is `0`, which Pekko rejects.
  #[must_use]
  pub const fn snapshot_every(
    number_of_events: u64,
    keep_n_snapshots: u64,
    delete_events_on_snapshot: bool,
  ) -> Option<Self> {
    if number_of_events == 0 || keep_n_snapshots == 0 {
      None
    } else {
      Some(Self::SnapshotEvery { number_of_events, keep_n_snapshots, delete_events_on_snapshot })
    }
  }

  /// Returns `true` when the event at `sequence_nr` triggers an automatic snapshot.
  #[must_use]
  pub const fn snapshot_when(self, sequence_nr: u64) -> bool {
    match self {
      | Self::Disabled => false,
      | Self::SnapshotEvery { number_of_events, .. } => {
        number_of_events != 0 && sequence_nr.is_multiple_of(number_of_events)
      },
    }
  }

  /// Returns the highest sequence number older than the kept batches of a snapshot at
  /// `snapshot_sequence_nr`: the snapshot minus `keep_n_snapshots * number_of_events`, at least `0`.
  #[must_use]
  pub const fn delete_upper_sequence_nr(self, snapshot_sequence_nr: u64) -> u64 {
    match self {
      | Self::Disabled => 0,
      | Self::SnapshotEvery { number_of_events, keep_n_snapshots, .. } => {
        match keep_n_snapshots.checked_mul(number_of_events) {
          | Some(kept) => snapshot_sequence_nr.saturating_sub(kept),
          | None => 0,
        }
      },
    }
  }

  /// Returns the inclusive upper bound of events to delete after the snapshot at
  /// `snapshot_sequence_nr` was saved, or `None` when no event is deleted.
  ///
  /// When the snapshot store keeps only one snapshot, every event up to the snapshot is deleted.
  #[must_use]
  pub const fn events_to_delete(self, snapshot_sequence_nr: u64, only_one_snapshot: bool) -> Option<u64> {
    match self {
      | Self::SnapshotEvery { delete_events_on_snapshot: true, .. } => {
        if only_one_snapshot {
          Some(snapshot_sequence_nr)
        } else {
          Some(self.delete_upper_sequence_nr(snapshot_sequence_nr))
        }
      },
      | _ => None,
    }
  }
}
