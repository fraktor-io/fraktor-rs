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

//! Outcomes delivered by [`crate::lifecycle::PersistentActor`] to the actor implementation.

use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord},
  snapshot::{SnapshotError, SnapshotRecord},
};

/// Observation or callback notification emitted by the persistence lifecycle machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PersistenceOutcome<M> {
  /// A persisted snapshot is offered to the actor; reply via `accept_snapshot`.
  SnapshotOffer(SnapshotRecord),
  /// A surviving replayed event is delivered to the actor.
  RecoveredEvent(JournalRecord),
  /// Recovery finished with the journal's high-water mark and the actor's resulting position.
  RecoveryCompleted {
    /// High-water mark reported by the journal (`RecoverySuccess(H)`).
    highest_sequence_nr: u64,
    /// Actor's sequence position `max(H, last_sequence_nr)`.
    last_sequence_nr: u64,
  },
  /// Recovery failed due to a journal or replay-filter error.
  RecoveryFailed(JournalError),
  /// Snapshot loading failed during recovery.
  SnapshotLoadFailed(SnapshotError),
  /// A persisted event was committed by the journal.
  Persisted {
    /// Committed sequence number.
    sequence_nr: u64,
    /// Persisted journal record.
    record: JournalRecord,
  },
  /// The journal rejected a write batch; the actor remains alive and resumes processing.
  ///
  /// The sequence numbers of the batch stay used: the next write continues after them.
  PersistRejected {
    /// First sequence number of the rejected batch.
    sequence_nr: u64,
    /// Rejection reason reported by the journal.
    reason: JournalError,
  },
  /// A store-level failure or timeout occurred during persistence; commit status is uncertain.
  PersistFailed {
    /// Underlying storage or timeout error.
    cause: JournalError,
    /// `true` when the store may have committed the write despite the failure.
    uncertain_commit: bool,
  },
  /// An incoming command may be handled immediately.
  CommandReady(M),
  /// An incoming command was stashed while recovering or persisting.
  CommandStashed,
  /// The stash is full and could not accept the incoming command.
  StashOverflow(M),
  /// The actor is stopping or stopped and discarded the incoming command.
  CommandDiscarded(M),
  /// A snapshot was saved; retention deletions may follow.
  SnapshotSaved {
    /// Sequence number of the saved snapshot.
    sequence_nr: u64,
  },
  /// Saving a snapshot failed (non-fatal).
  SnapshotSaveFailed(SnapshotError),
  /// The actor reached the terminal stopped state.
  Stopped,
}
