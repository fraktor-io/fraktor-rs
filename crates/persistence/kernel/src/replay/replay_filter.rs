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

use alloc::{collections::VecDeque, string::String, vec, vec::Vec};
use core::mem;

use fraktor_persistence_port::journal::{JournalError, JournalRecord};

use super::ReplayFilterMode;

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
  max_old_writers: usize,
  buffer: VecDeque<JournalRecord>,
  /// Replaced writers, the one seen first at the front.
  old_writers: VecDeque<String>,
  /// Empty before the first record and while records carry no writer.
  current_writer: String,
  /// Last valid sequence number of the current writer.
  current_seq_nr: u64,
  warnings: u64,
  failed: bool,
}

impl ReplayFilter {
  /// Creates a new filter with the given policy, buffer window, and old-writer history bound.
  #[must_use]
  pub fn new(mode: ReplayFilterMode, window_size: usize, max_old_writers: usize) -> Self {
    Self {
      mode,
      window_size: window_size.max(1),
      max_old_writers: max_old_writers.max(1),
      buffer: VecDeque::new(),
      old_writers: VecDeque::new(),
      current_writer: String::new(),
      current_seq_nr: 0,
      warnings: 0,
      failed: false,
    }
  }

  /// Returns the number of invalid records that [`ReplayFilterMode::RepairByDiscardOld`] discarded
  /// or [`ReplayFilterMode::Warn`] kept.
  #[must_use]
  pub const fn warnings(&self) -> u64 {
    self.warnings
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
        expected_min: self.current_seq_nr.saturating_add(1),
        actual: record.sequence_nr,
      });
    }
    if self.mode == ReplayFilterMode::Off {
      return Ok(vec![record]);
    }
    if record.writer_uuid == self.current_writer {
      if record.sequence_nr < self.current_seq_nr {
        self.handle_invalid(record, self.current_seq_nr)?;
      } else {
        self.current_seq_nr = record.sequence_nr;
        self.buffer.push_back(record);
      }
    } else if self.old_writers.contains(&record.writer_uuid) {
      self.handle_invalid(record, self.current_seq_nr.saturating_add(1))?;
    } else {
      self.switch_writer(record)?;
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

  fn handle_invalid(&mut self, record: JournalRecord, expected_min: u64) -> Result<(), JournalError> {
    if self.mode == ReplayFilterMode::Fail {
      return Err(self.cancel(expected_min, record.sequence_nr));
    }
    self.warnings = self.warnings.saturating_add(1);
    if self.mode == ReplayFilterMode::Warn {
      self.buffer.push_back(record);
    }
    Ok(())
  }

  fn switch_writer(&mut self, record: JournalRecord) -> Result<(), JournalError> {
    let replaced = self.buffer.iter().filter(|entry| entry.sequence_nr >= record.sequence_nr);
    let (count, highest) =
      replaced.fold((0_u64, 0), |(count, highest), entry| (count + 1, entry.sequence_nr.max(highest)));
    if count > 0 && self.mode == ReplayFilterMode::Fail {
      return Err(self.cancel(highest.saturating_add(1), record.sequence_nr));
    }
    if self.mode == ReplayFilterMode::RepairByDiscardOld {
      self.buffer.retain(|entry| entry.sequence_nr < record.sequence_nr);
    }
    self.warnings = self.warnings.saturating_add(count);
    let previous = mem::replace(&mut self.current_writer, record.writer_uuid.clone());
    self.remember_old_writer(previous);
    self.current_seq_nr = record.sequence_nr;
    self.buffer.push_back(record);
    Ok(())
  }

  fn remember_old_writer(&mut self, writer: String) {
    if writer.is_empty() || self.old_writers.contains(&writer) {
      return;
    }
    self.old_writers.push_back(writer);
    if self.old_writers.len() > self.max_old_writers {
      self.old_writers.pop_front();
    }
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
