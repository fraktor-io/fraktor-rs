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

//! Deterministic fault-injection events for [`crate::memory::InMemoryJournal`].

use fraktor_persistence_port::journal::JournalError;

/// One-shot fault injected into the next matching [`crate::memory::InMemoryJournal`] operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournalFault {
  /// Rejects only the batch at `batch_index` with [`JournalError::Rejected`] while allowing other batches.
  RejectBatch {
    /// Zero-based index of the batch to reject in the next `write_messages` call.
    batch_index: usize,
    /// Rejection reason message.
    reason: String,
  },
  /// Fails the entire next `write_messages` call with an outer [`JournalError`].
  WriteFail(JournalError),
  /// Returns up to `prefix_len` rows read in the current page followed by `cause` as a `ReplayFailure`.
  ReplayFailAfter {
    /// Maximum prefix length delivered before failing (still bounded by `ReplayRead::max`).
    prefix_len: usize,
    /// Underlying error terminating the replay call.
    cause: JournalError,
  },
  /// Fails the next `read_highest_sequence_nr` call with the supplied error.
  ReadHighestFail(JournalError),
  /// Fails the next `delete_messages_to` call with the supplied error.
  DeleteFail(JournalError),
}
