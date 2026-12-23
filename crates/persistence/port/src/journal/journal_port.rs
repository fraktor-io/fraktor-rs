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

use alloc::vec::Vec;

use crate::{
  journal::{JournalError, JournalRecord, JournalWriteBatch, ReplayFailure, ReplayRead},
  PortFuture,
};

/// Ordered batch decisions on success, or a failure of the entire write.
pub type WriteResult = Result<Vec<Result<(), JournalError>>, JournalError>;

/// One raw page, or the prefix read before the store failed.
pub type ReplayResult = Result<Vec<JournalRecord>, ReplayFailure>;

/// Non-blocking journal plugin contract for persisting, replaying, and deleting events.
///
/// Start storage work on the first poll. A dropped write may have committed.
/// Callers cannot infer that retrying is safe from cancellation alone.
pub trait JournalPort: Send + Sync + 'static {
  /// Operation borrowing the journal while it persists owned batches.
  type WriteFuture<'a>: PortFuture<Output = WriteResult> + 'a
  where
    Self: 'a;
  /// Operation borrowing the journal and the replay identifier.
  type ReplayFuture<'a>: PortFuture<Output = ReplayResult> + 'a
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
  ///
  /// Only the owner can start a write.
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::journal::JournalPort;
  /// fn shared<J: JournalPort>(journal: &J) {
  ///   drop(journal.write_messages(Vec::new()));
  /// }
  /// ```
  ///
  /// A live write future keeps the exclusive borrow.
  ///
  /// ```compile_fail,E0502
  /// use fraktor_persistence_port::journal::JournalPort;
  /// fn overlap<J: JournalPort>(journal: &mut J) {
  ///   let write = journal.write_messages(Vec::new());
  ///   drop(journal.read_highest_sequence_nr("orders", 0));
  ///   drop(write);
  /// }
  /// ```
  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_>;

  /// Reads at most `read.max` raw records in storage replay order within the inclusive range.
  ///
  /// Return an empty page without reading for zero capacity or an inverted range.
  /// Otherwise an empty success means exhaustion. Stay pending while waiting for the
  /// first row. Return a ready prefix promptly if the next row would block.
  /// Continue a short page at the next raw offset, even at the upper sequence number.
  /// Preserve deletion markers and all writers. Keep positions stable for the session and
  /// batch across repeated reads, or fail if the view expires. Never allocate directly
  /// from an unchecked limit. On failure return the records already read in this
  /// call (also bounded by `max`) with the cause, even when the last record filled the page.
  fn replay_messages<'a>(&'a self, read: ReplayRead<'a>) -> Self::ReplayFuture<'a>;

  /// Deletes all persisted records for `persistence_id` up to and including `to_sequence_nr`.
  ///
  /// ```compile_fail,E0596
  /// use fraktor_persistence_port::journal::JournalPort;
  /// fn shared<J: JournalPort>(journal: &J) {
  ///   drop(journal.delete_messages_to("orders", 1));
  /// }
  /// ```
  fn delete_messages_to<'a>(&'a mut self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a>;

  /// Reads the highest persisted sequence number for `persistence_id`, returning zero if none exist.
  /// The search hint `from_sequence_nr` does not impose a lower bound on the result.
  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a>;
}
