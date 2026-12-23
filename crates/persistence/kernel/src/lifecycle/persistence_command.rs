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

//! Owned sans-IO commands emitted by [`crate::lifecycle::PersistentActor`].

use alloc::{string::String, vec::Vec};
use core::time::Duration;

use fraktor_persistence_port::{
  journal::JournalWriteBatch,
  snapshot::{SnapshotRecord, SnapshotSelection},
};

/// Owned storage or supervision request produced by the persistence kernel for an adaptor to execute.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PersistenceCommand {
  /// Load the newest snapshot matching `selection`.
  LoadSnapshot {
    /// Active recovery session identifier.
    session_id: u64,
    /// Recovery step correlation identifier.
    batch_id: u64,
    /// Owning entity identifier.
    persistence_id: String,
    /// Inclusive snapshot selection bounds.
    selection: SnapshotSelection,
  },
  /// Query the journal's highest persisted sequence number.
  ReadHighestSequenceNr {
    /// Active recovery session identifier.
    session_id: u64,
    /// Recovery step correlation identifier.
    batch_id: u64,
    /// Owning entity identifier.
    persistence_id: String,
    /// Advisory lower-bound search hint.
    from_sequence_nr: u64,
  },
  /// Read one bounded raw page of journal records.
  ReplayPage {
    /// Active recovery session identifier.
    session_id: u64,
    /// Logical replay batch identifier.
    batch_id: u64,
    /// Owning entity identifier.
    persistence_id: String,
    /// Inclusive lower sequence number.
    from_sequence_nr: u64,
    /// Inclusive upper sequence number.
    to_sequence_nr: u64,
    /// Raw row offset within the fixed range.
    raw_offset: u64,
    /// Maximum raw rows for this page.
    max: u64,
  },
  /// Persist one or more atomic write batches to the journal.
  WriteBatch {
    /// Active session identifier.
    session_id: u64,
    /// Write batch correlation identifier.
    batch_id: u64,
    /// Ordered atomic write batches.
    batches: Vec<JournalWriteBatch>,
  },
  /// Save a snapshot record to the snapshot store.
  SaveSnapshot {
    /// Active session identifier.
    session_id: u64,
    /// Snapshot payload and metadata to save.
    record: SnapshotRecord,
  },
  /// Delete older snapshots matching `selection` for retention enforcement.
  ///
  /// Report the result to
  /// [`PersistentActor::on_snapshots_deleted`](super::PersistentActor::on_snapshots_deleted), so that
  /// retention can ask for the next snapshot.
  DeleteSnapshots {
    /// Active session identifier.
    session_id: u64,
    /// Owning entity identifier.
    persistence_id: String,
    /// Inclusive bounds of snapshots to delete.
    selection: SnapshotSelection,
  },
  /// Delete journal messages up to and including `to_sequence_nr` for retention enforcement.
  ///
  /// Report the result to
  /// [`PersistentActor::on_messages_deleted`](super::PersistentActor::on_messages_deleted), which
  /// deletes the older snapshots next.
  DeleteMessages {
    /// Active session identifier.
    session_id: u64,
    /// Owning entity identifier.
    persistence_id: String,
    /// Inclusive upper sequence number to delete.
    to_sequence_nr: u64,
  },
  /// Call [`crate::lifecycle::PersistentActor::restart`] after `delay`, following an uncertain write failure.
  ScheduleBackoff {
    /// 1-based retry attempt number.
    attempt: u32,
    /// Time to wait before restarting.
    delay: Duration,
  },
  /// Stop the persistent actor.
  ///
  /// Take the commands it still holds with [`crate::lifecycle::PersistentActor::take_unhandled`].
  StopActor,
}
