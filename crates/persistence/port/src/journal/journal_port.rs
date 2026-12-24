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

//! Non-blocking journal operations.

use alloc::{boxed::Box, vec::Vec};

use crate::{
  journal::{JournalError, JournalRecord, JournalWriteBatch},
  PortFuture,
};

/// Ordered batch decisions on success, or a failure of the entire write.
pub type WriteResult = Result<Vec<Result<(), JournalError>>, JournalError>;

/// Takes the events of a replay, one at a time.
///
/// A journal may call it on any thread, before the replay completes
/// (`AsyncRecovery.scala:33-35, 52-53`). An error means that the caller wants no more events.
pub type RecoveryCallback = Box<dyn FnMut(JournalRecord) -> Result<(), JournalError> + Send>;

/// Non-blocking journal plugin contract for persisting, replaying, and deleting events.
///
/// Start storage work on the first poll. A dropped write may have committed.
/// Callers cannot infer that retrying is safe from cancellation alone.
///
/// Calls may overlap, so a plugin guards its own state. A write that waits for its store must
/// not hold up the calls for other persistence IDs. As in Pekko, the persistent actor orders the
/// writes of one persistence ID: it starts the next write after the previous one has completed.
pub trait JournalPort: Send + Sync + 'static {
  /// Operation borrowing the journal while it persists owned batches.
  type WriteFuture<'a>: PortFuture<Output = WriteResult> + 'a
  where
    Self: 'a;
  /// Operation borrowing the journal and the replay identifier.
  type ReplayFuture<'a>: PortFuture<Output = Result<(), JournalError>> + 'a
  where
    Self: 'a;
  /// Operation deleting records through an inclusive sequence number.
  type DeleteFuture<'a>: PortFuture<Output = Result<(), JournalError>> + 'a
  where
    Self: 'a;
  /// Operation reading the journal's high-water mark.
  type HighestSeqNrFuture<'a>: PortFuture<Output = Result<u64, JournalError>> + 'a
  where
    Self: 'a;

  /// Persists atomic batches. On success return one decision per input batch in order, or an empty
  /// `Vec` when every batch is stored (`AsyncWriteJournal.scala:264-277, 462-482`):
  ///
  /// - `Err` for a batch, with an error of any kind, rejects it. Return it only when none of the
  ///   events of the batch is stored, for example because one of them cannot be serialized. The
  ///   persistent actor continues.
  /// - When it is uncertain whether events are stored, fail the whole call with the outer error.
  /// - Report connection problems of the store with the outer error, never as a rejection.
  /// - Any other number of decisions fails the write.
  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_>;

  /// Hands the events of `persistence_id` from `from_sequence_nr` to `to_sequence_nr`, both
  /// included, to `recovery_callback`, one at a time and in the order of their sequence numbers
  /// (`AsyncRecovery.scala:26-56`).
  ///
  /// - Complete only when every event was handed over. After that, do not use the callback again.
  /// - Hand over at most `max` events, the first ones. Any of the numbers may be `u64::MAX`, so do
  ///   not allocate for them.
  /// - Leave out the events that were deleted.
  /// - Events of several writers can have the same sequence number. Hand over all that are stored,
  ///   because the replay filter chooses between them.
  /// - Fail when an event cannot be read. The events before it may have been handed over.
  /// - When the callback returns an error, stop and fail with that error.
  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a>;

  /// Deletes all persisted records for `persistence_id` up to and including `to_sequence_nr`.
  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a>;

  /// Reads the highest persisted sequence number for `persistence_id`, returning zero if none exist.
  /// The search hint `from_sequence_nr` does not impose a lower bound on the result.
  ///
  /// It is highly recommended that this completes only after every outstanding write of
  /// `persistence_id` has finished, dropped writes included (`AsyncWriteJournal.scala:500-506`).
  /// Otherwise the actor can use a sequence number that such a write still stores.
  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a>;
}
