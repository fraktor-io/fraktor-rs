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

//! Persistence-specific lifecycle signals (`EventSourcedSignal.scala:25-150`).

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use super::{DeletionTarget, SnapshotMetadata};

/// Persistence lifecycle signals emitted by [`EventSourcedEffector`](crate::EventSourcedEffector)
/// (`EventSourcedSignal.scala:25-150`).
#[derive(Clone, Debug)]
pub enum EventSourcedSignal {
  /// Recovery finished successfully (`RecoveryCompleted`).
  RecoveryCompleted,
  /// Snapshot loading or event replay failed (`RecoveryFailed`).
  RecoveryFailed(ActorError),
  /// A journal write failed (`JournalPersistFailed`).
  JournalPersistFailed(ActorError),
  /// A journal write was rejected (`JournalPersistRejected`).
  JournalPersistRejected(ActorError),
  /// A snapshot was saved successfully (`SnapshotCompleted`).
  SnapshotCompleted(SnapshotMetadata),
  /// Saving a snapshot failed (`SnapshotFailed`).
  SnapshotFailed {
    /// Metadata of the snapshot that failed to save.
    metadata: SnapshotMetadata,
    /// Failure cause reported by the snapshot store.
    cause: ActorError,
  },
  /// Snapshot deletion completed (`DeleteSnapshotsCompleted`).
  DeleteSnapshotsCompleted(DeletionTarget),
  /// Snapshot deletion failed (`DeleteSnapshotsFailed`).
  DeleteSnapshotsFailed {
    /// Deletion target that failed.
    target: DeletionTarget,
    /// Failure cause reported by the snapshot store.
    cause: ActorError,
  },
  /// Event deletion completed up to `to_sequence_nr` (`DeleteEventsCompleted`).
  DeleteEventsCompleted {
    /// Inclusive upper sequence number deleted.
    to_sequence_nr: u64,
  },
  /// Event deletion failed (`DeleteEventsFailed`).
  DeleteEventsFailed {
    /// Inclusive upper sequence number targeted for deletion.
    to_sequence_nr: u64,
    /// Failure cause reported by the journal.
    cause: ActorError,
  },
}
