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

//! Atomic write batch of serialized journal records for a single persistence identifier.

use alloc::{string::String, vec::Vec};

use crate::journal::{JournalError, JournalRecord};

/// A batch of [`JournalRecord`] entries that must be persisted atomically for one entity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalWriteBatch {
  persistence_id: String,
  records: Vec<JournalRecord>,
}

impl JournalWriteBatch {
  /// Creates an atomic write batch for `persistence_id`.
  ///
  /// # Errors
  ///
  /// Returns [`JournalError::Rejected`] if any record's `persistence_id` differs from
  /// `persistence_id`.
  pub fn new(persistence_id: String, records: Vec<JournalRecord>) -> Result<Self, JournalError> {
    if records.iter().any(|record| record.persistence_id != persistence_id) {
      return Err(JournalError::Rejected("record persistence_id mismatch".into()));
    }
    Ok(Self { persistence_id, records })
  }

  /// Returns the persistence identifier that owns this batch.
  #[must_use]
  pub fn persistence_id(&self) -> &str {
    &self.persistence_id
  }

  /// Returns the ordered records in this batch.
  #[must_use]
  pub fn records(&self) -> &[JournalRecord] {
    &self.records
  }

  /// Consumes the batch and returns its records.
  #[must_use]
  pub fn into_records(self) -> Vec<JournalRecord> {
    self.records
  }

  /// Returns the lowest sequence number in this batch, or `None` if empty.
  #[must_use]
  pub fn lowest_sequence_nr(&self) -> Option<u64> {
    self.records.iter().map(|record| record.sequence_nr).min()
  }

  /// Returns the highest sequence number in this batch, or `None` if empty.
  #[must_use]
  pub fn highest_sequence_nr(&self) -> Option<u64> {
    self.records.iter().map(|record| record.sequence_nr).max()
  }

  /// Returns `true` if the batch contains no records.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.records.is_empty()
  }

  /// Returns the number of records in this batch.
  #[must_use]
  pub fn len(&self) -> usize {
    self.records.len()
  }
}
