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

//! Borrowing snapshot store operations.

use crate::{
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection},
  PortFuture,
};

/// Snapshot storage. Calls may overlap, so a store guards its own state.
/// Start storage work on the first poll.
/// Dropping a polled operation does not guarantee that the store rolled it back.
pub trait SnapshotStorePort: Send + Sync + 'static {
  /// Selecting a snapshot.
  type LoadFuture<'a>: PortFuture<Output = Result<Option<SnapshotRecord>, SnapshotError>> + 'a
  where
    Self: 'a;
  /// Persisting a snapshot.
  type SaveFuture<'a>: PortFuture<Output = Result<(), SnapshotError>> + 'a
  where
    Self: 'a;
  /// Deleting by sequence number and optional timestamp.
  type DeleteFuture<'a>: PortFuture<Output = Result<(), SnapshotError>> + 'a
  where
    Self: 'a;
  /// Deleting by selection criteria.
  type DeleteManyFuture<'a>: PortFuture<Output = Result<(), SnapshotError>> + 'a
  where
    Self: 'a;

  /// Loads the newest snapshot for `persistence_id` within the inclusive bounds.
  /// Return `Ok(None)` when no snapshot matches. Propagate store failures as `Err`.
  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a>;

  /// Persists an owned snapshot.
  ///
  /// After an error or a timeout, the host calls [`Self::delete_snapshot`] with the sequence number and without a
  /// timestamp, because the store may have kept the data.
  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_>;

  /// Deletes the snapshot at `sequence_nr` for `persistence_id`. A supplied timestamp
  /// must also match.
  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a>;

  /// Deletes all snapshots for `persistence_id` within the inclusive bounds.
  fn delete_snapshots<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection)
    -> Self::DeleteManyFuture<'a>;
}
