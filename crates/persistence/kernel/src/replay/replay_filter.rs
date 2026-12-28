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

//! Sliding-window writer filter preserving Apache Pekko v2.0.0 `ReplayFilter` semantics.

use alloc::{collections::VecDeque, format, string::ToString, vec, vec::Vec};
use core::{mem, num::NonZeroUsize};

use fraktor_persistence_kernel_domain::journal::{ReplayFilterBounds, ReplayFilterConfigError};
use fraktor_persistence_port::journal::{JournalError, JournalRecord};

use super::{Admission, ReplayFilterIssue, ReplayFilterMode, WriterHistory};

/// Detects and resolves overlapping writers and sequence numbers that go back, across replay
/// pages and batch markers.
///
/// A record is invalid when it comes from a writer that a newer one has replaced, or when its
/// sequence number is lower than the last one of the same writer. When a new writer starts at or
/// below the number of a buffered record, that buffered record is the invalid one.
#[derive(Clone, Debug)]
pub struct ReplayFilter {
  mode: ReplayFilterMode,
  window_size: usize,
  buffer: VecDeque<JournalRecord>,
  history: WriterHistory,
  warnings: u64,
  issues: Vec<ReplayFilterIssue>,
  failed: bool,
}

impl ReplayFilter {
  /// Creates a new filter with the given policy, buffer window, and old-writer history bound.
  ///
  /// # Errors
  ///
  /// Returns [`ReplayFilterConfigError::ZeroWindowSize`] when `window_size == 0` or
  /// [`ReplayFilterConfigError::ZeroMaxOldWriters`] when `max_old_writers == 0`
  /// (`ReplayFilter.scala:40-41`).
  pub fn new(
    mode: ReplayFilterMode,
    window_size: usize,
    max_old_writers: usize,
  ) -> Result<Self, ReplayFilterConfigError> {
    let bounds = ReplayFilterBounds::new(
      u64::try_from(window_size).unwrap_or(u64::MAX),
      u64::try_from(max_old_writers).unwrap_or(u64::MAX),
    )?;
    let window = usize::try_from(bounds.window_size()).unwrap_or(window_size);
    let max_old = usize::try_from(bounds.max_old_writers()).unwrap_or(max_old_writers);
    Ok(Self {
      mode,
      window_size: window,
      buffer: VecDeque::new(),
      history: WriterHistory::new(max_old),
      warnings: 0,
      issues: Vec::new(),
      failed: false,
    })
  }

  /// Creates a new filter from already-validated positive bounds.
  #[must_use]
  pub const fn from_non_zero(mode: ReplayFilterMode, window_size: NonZeroUsize, max_old_writers: NonZeroUsize) -> Self {
    Self {
      mode,
      window_size: window_size.get(),
      buffer: VecDeque::new(),
      history: WriterHistory::new(max_old_writers.get()),
      warnings: 0,
      issues: Vec::new(),
      failed: false,
    }
  }

  /// Returns the number of invalid records that [`ReplayFilterMode::RepairByDiscardOld`] discarded
  /// or [`ReplayFilterMode::Warn`] kept.
  #[must_use]
  pub const fn warnings(&self) -> u64 {
    self.warnings
  }

  /// Returns all undrained invalid-event diagnostics recorded so far.
  #[must_use]
  pub fn issues(&self) -> &[ReplayFilterIssue] {
    &self.issues
  }

  /// Drains and returns all invalid-event diagnostics recorded since the last drain.
  #[must_use]
  pub fn drain_issues(&mut self) -> Vec<ReplayFilterIssue> {
    mem::take(&mut self.issues)
  }

  /// Returns `true` if a [`ReplayFilterMode::Fail`] violation cleared and cancelled the filter.
  #[must_use]
  pub const fn is_failed(&self) -> bool {
    self.failed
  }

  /// Feeds one non-deleted record into the filter, returning any records ready to emit.
  ///
  /// # Errors
  ///
  /// Returns [`JournalError::InvalidSequence`] in [`ReplayFilterMode::Fail`] when a record is
  /// invalid, clearing the internal buffer and cancelling the filter.
  pub fn push(&mut self, record: JournalRecord) -> Result<Vec<JournalRecord>, JournalError> {
    if self.failed {
      return Err(JournalError::InvalidSequence {
        expected_min: self.history.sequence_nr().saturating_add(1),
        actual: record.sequence_nr,
      });
    }
    if self.mode == ReplayFilterMode::Off {
      return Ok(vec![record]);
    }
    match self.history.admit(&record.writer_uuid, record.sequence_nr) {
      | Admission::SameWriter => self.buffer.push_back(record),
      | Admission::NewWriter => self.switch_writer(record)?,
      | Admission::WentBack => self.handle_invalid(record, true, self.history.sequence_nr())?,
      | Admission::OldWriter => self.handle_invalid(record, false, self.history.sequence_nr().saturating_add(1))?,
    }
    Ok(self.release_full_window())
  }

  /// Flushes all surviving buffered records in replay order.
  ///
  /// Call this on clean recovery completion or before reporting an ordinary journal failure.
  /// Returns an empty vector if the filter was cancelled by a filter failure.
  #[must_use]
  pub fn flush(&mut self) -> Vec<JournalRecord> {
    if self.failed {
      return Vec::new();
    }
    self.buffer.drain(..).collect()
  }

  fn handle_invalid(&mut self, record: JournalRecord, went_back: bool, expected_min: u64) -> Result<(), JournalError> {
    let is_error = self.mode == ReplayFilterMode::Fail;
    let message = if went_back {
      format!(
        "Invalid replayed event [sequenceNr={}, writerUUID={}] as the sequenceNr should be equal to or greater than \
         already-processed event [sequenceNr={}, writerUUID={}] from the same writer, for the same persistenceId [{}]. \
         Perhaps, events were journaled out of sequence, or duplicate persistenceId for different entities?",
        record.sequence_nr,
        record.writer_uuid,
        self.history.sequence_nr(),
        self.history.writer(),
        record.persistence_id
      )
    } else {
      format!(
        "Invalid replayed event [sequenceNr={}, writerUUID={}]. There was already a newer writer whose last replayed \
         event was [sequenceNr={}, writerUUID={}] for the same persistenceId [{}]. Perhaps, the old writer kept \
         journaling messages after the new writer created, or duplicate persistenceId for different entities?",
        record.sequence_nr,
        record.writer_uuid,
        self.history.sequence_nr(),
        self.history.writer(),
        record.persistence_id
      )
    };
    self.issues.push(ReplayFilterIssue {
      persistence_id: record.persistence_id.to_string(),
      sequence_nr: record.sequence_nr,
      writer_uuid: record.writer_uuid.to_string(),
      is_error,
      message,
    });
    if is_error {
      return Err(self.cancel(expected_min, record.sequence_nr));
    }
    self.warnings = self.warnings.saturating_add(1);
    if self.mode == ReplayFilterMode::Warn {
      self.buffer.push_back(record);
    }
    Ok(())
  }

  fn switch_writer(&mut self, record: JournalRecord) -> Result<(), JournalError> {
    let is_error = self.mode == ReplayFilterMode::Fail;
    let mut count = 0_u64;
    for entry in &self.buffer {
      if entry.sequence_nr >= record.sequence_nr {
        count += 1;
        self.issues.push(ReplayFilterIssue {
          persistence_id: record.persistence_id.to_string(),
          sequence_nr: record.sequence_nr,
          writer_uuid: record.writer_uuid.to_string(),
          is_error,
          message: format!(
            "Invalid replayed event [sequenceNr={}, writerUUID={}] from a new writer. An older writer already sent an \
             event [sequenceNr={}, writerUUID={}] whose sequence number was equal or greater for the same \
             persistenceId [{}]. Perhaps, the new writer journaled the event out of sequence, or duplicate \
             persistenceId for different entities?",
            record.sequence_nr, record.writer_uuid, entry.sequence_nr, entry.writer_uuid, record.persistence_id
          ),
        });
        if is_error {
          return Err(self.cancel(entry.sequence_nr.saturating_add(1), record.sequence_nr));
        }
      }
    }
    if self.mode == ReplayFilterMode::RepairByDiscardOld {
      self.buffer.retain(|entry| entry.sequence_nr < record.sequence_nr);
    }
    self.warnings = self.warnings.saturating_add(count);
    self.buffer.push_back(record);
    Ok(())
  }

  fn release_full_window(&mut self) -> Vec<JournalRecord> {
    let excess = (self.buffer.len() + 1).saturating_sub(self.window_size);
    self.buffer.drain(..excess).collect()
  }

  fn cancel(&mut self, expected_min: u64, actual: u64) -> JournalError {
    self.buffer.clear();
    self.failed = true;
    JournalError::InvalidSequence { expected_min, actual }
  }
}
