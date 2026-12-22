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

use alloc::{
  collections::{BTreeSet, VecDeque},
  string::String,
  vec,
  vec::Vec,
};

use fraktor_persistence_port::journal::{JournalError, JournalRecord};

use super::ReplayFilterMode;

/// Detects and resolves overlapping writers across replay pages and batch markers.
#[derive(Clone, Debug)]
pub struct ReplayFilter {
  mode: ReplayFilterMode,
  window_size: usize,
  max_old_writers: usize,
  buffer: VecDeque<JournalRecord>,
  old_writers: BTreeSet<String>,
  current_writer: Option<String>,
  highest_seq_nr: u64,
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
      old_writers: BTreeSet::new(),
      current_writer: None,
      highest_seq_nr: 0,
      warnings: 0,
      failed: false,
    }
  }

  /// Returns the number of writer-overlap warnings observed in [`ReplayFilterMode::Warn`].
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
  /// Returns [`JournalError::InvalidSequence`] in [`ReplayFilterMode::Fail`] when overlapping
  /// or stale writers are detected, clearing the internal buffer and cancelling the filter.
  pub fn push(&mut self, record: JournalRecord) -> Result<Vec<JournalRecord>, JournalError> {
    if self.failed {
      return Err(JournalError::InvalidSequence {
        expected_min: self.highest_seq_nr.saturating_add(1),
        actual: record.sequence_nr,
      });
    }
    if self.mode == ReplayFilterMode::Off {
      self.highest_seq_nr = self.highest_seq_nr.max(record.sequence_nr);
      return Ok(vec![record]);
    }
    if self.old_writers.contains(&record.writer_uuid) {
      return self.handle_old_writer(record);
    }
    if let Some(ref current) = self.current_writer {
      if *current != record.writer_uuid {
        let previous = current.clone();
        if record.sequence_nr <= self.highest_seq_nr {
          return self.handle_overlap(record, previous);
        }
        self.record_old_writer(previous);
      }
    }
    self.current_writer = Some(record.writer_uuid.clone());
    self.highest_seq_nr = self.highest_seq_nr.max(record.sequence_nr);
    self.buffer.push_back(record);
    Ok(self.drain_overflow())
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

  fn handle_old_writer(&mut self, record: JournalRecord) -> Result<Vec<JournalRecord>, JournalError> {
    match self.mode {
      | ReplayFilterMode::Fail => {
        self.cancel();
        Err(JournalError::InvalidSequence {
          expected_min: self.highest_seq_nr.saturating_add(1),
          actual: record.sequence_nr,
        })
      },
      | ReplayFilterMode::RepairByDiscardOld => Ok(Vec::new()),
      | ReplayFilterMode::Warn => {
        self.warnings = self.warnings.saturating_add(1);
        self.buffer.push_back(record);
        Ok(self.drain_overflow())
      },
      | ReplayFilterMode::Off => Ok(vec![record]),
    }
  }

  fn handle_overlap(&mut self, record: JournalRecord, previous: String) -> Result<Vec<JournalRecord>, JournalError> {
    match self.mode {
      | ReplayFilterMode::Fail => {
        self.cancel();
        Err(JournalError::InvalidSequence {
          expected_min: self.highest_seq_nr.saturating_add(1),
          actual: record.sequence_nr,
        })
      },
      | ReplayFilterMode::RepairByDiscardOld => {
        self.record_old_writer(previous);
        let incoming_seq = record.sequence_nr;
        let incoming_writer = record.writer_uuid.clone();
        self.buffer.retain(|entry| entry.sequence_nr < incoming_seq || entry.writer_uuid == incoming_writer);
        self.current_writer = Some(incoming_writer);
        self.highest_seq_nr = incoming_seq;
        self.buffer.push_back(record);
        Ok(self.drain_overflow())
      },
      | ReplayFilterMode::Warn => {
        self.warnings = self.warnings.saturating_add(1);
        self.current_writer = Some(record.writer_uuid.clone());
        self.highest_seq_nr = self.highest_seq_nr.max(record.sequence_nr);
        self.buffer.push_back(record);
        Ok(self.drain_overflow())
      },
      | ReplayFilterMode::Off => Ok(vec![record]),
    }
  }

  fn record_old_writer(&mut self, writer: String) {
    if self.old_writers.len() >= self.max_old_writers && !self.old_writers.contains(&writer) {
      self.old_writers.pop_first();
    }
    self.old_writers.insert(writer);
  }

  fn drain_overflow(&mut self) -> Vec<JournalRecord> {
    let mut ready = Vec::new();
    while self.buffer.len() > self.window_size {
      if let Some(front) = self.buffer.pop_front() {
        ready.push(front);
      }
    }
    ready
  }

  fn cancel(&mut self) {
    self.buffer.clear();
    self.failed = true;
  }
}
