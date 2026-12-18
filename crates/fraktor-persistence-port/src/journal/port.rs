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

//! Sans-IO non-blocking journal plugin SPI.

use alloc::{boxed::Box, vec::Vec};

use crate::{
  journal::{JournalError, JournalRecord, JournalWriteBatch},
  PortCompletion,
};

/// Non-blocking journal plugin contract for persisting, replaying, and deleting events.
///
/// Implementations must not block the caller's thread and must invoke `completion` once the
/// operation finishes.
pub trait JournalPort: Send + Sync + 'static {
  /// Persists a sequence of atomic write batches.
  ///
  /// The outer `Result` reports store-level failures. On `Ok`, the returned vector has one
  /// `Result<(), JournalError>` per input batch in order, allowing individual batches to be
  /// rejected with [`JournalError::Rejected`] without failing the remaining batches.
  fn write_messages(
    &self,
    batches: Vec<JournalWriteBatch>,
    completion: PortCompletion<Result<Vec<Result<(), JournalError>>, JournalError>>,
  );

  /// Replays up to `max` persisted records for `persistence_id` within
  /// `from_sequence_nr..=to_sequence_nr` in ascending sequence order.
  ///
  /// Each recovered record is delivered incrementally to `on_record` before `completion` finishes,
  /// preserving already-replayed records if a later read fails.
  fn replay_messages(
    &self,
    persistence_id: &str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    on_record: Box<dyn FnMut(JournalRecord) + Send + 'static>,
    completion: PortCompletion<Result<(), JournalError>>,
  );

  /// Deletes all persisted records for `persistence_id` up to and including `to_sequence_nr`.
  fn delete_messages_to(
    &self,
    persistence_id: &str,
    to_sequence_nr: u64,
    completion: PortCompletion<Result<(), JournalError>>,
  );

  /// Reads the highest persisted sequence number for `persistence_id`, returning `0` if none exist.
  ///
  /// `from_sequence_nr` is a search hint where the journal may begin scanning, not a lower-bound
  /// filter on the returned sequence number.
  fn read_highest_sequence_nr(
    &self,
    persistence_id: &str,
    from_sequence_nr: u64,
    completion: PortCompletion<Result<u64, JournalError>>,
  );
}
