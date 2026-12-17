// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Lock-free rolling event log buffer (`RollingEventLogSimulationSpec.scala:34-217`).

use alloc::{vec, vec::Vec};

/// Fixed-entry ring buffer modeling Pekko Artery's `SnapshottableRollingEventLog` write protocol.
#[derive(Debug, Clone)]
pub struct RollingEventLog {
  entry_count: usize,
  head_pointer: usize,
  buffer: Vec<u8>,
}

impl RollingEventLog {
  /// Commit status byte indicating a completed, readable record.
  pub const COMMITTED: u8 = 0;
  /// Commit status byte indicating an in-progress write.
  pub const DIRTY: u8 = 1;
  /// Size of each record slot in bytes (`[status, writer_id, byte0, byte1]`).
  pub const ENTRY_SIZE: usize = 4;

  /// Creates a zero-initialized (all [`Self::COMMITTED`]) rolling event log with `entry_count` slots.
  ///
  /// # Panics
  ///
  /// Panics when `entry_count == 0`.
  #[must_use]
  pub fn new(entry_count: usize) -> Self {
    assert!(entry_count > 0, "entry_count must be greater than 0");
    Self { entry_count, head_pointer: 0, buffer: vec![Self::COMMITTED; entry_count * Self::ENTRY_SIZE] }
  }

  /// Atomically claims the next slot, returning `(seen_header, slot_offset)`.
  pub fn advance_header(&mut self) -> (usize, usize) {
    let seen_header = self.head_pointer;
    let slot_offset = seen_header % (self.entry_count * Self::ENTRY_SIZE);
    self.head_pointer += Self::ENTRY_SIZE;
    (seen_header, slot_offset)
  }

  /// Attempts to mark `slot_offset` as [`Self::DIRTY`], returning `false` if already dirty.
  pub fn try_mark_dirty(&mut self, slot_offset: usize) -> bool {
    if self.buffer[slot_offset] == Self::DIRTY {
      false
    } else {
      self.buffer[slot_offset] = Self::DIRTY;
      true
    }
  }

  /// Writes a single byte into the backing buffer at `offset`.
  pub fn write_byte(&mut self, offset: usize, value: u8) {
    self.buffer[offset] = value;
  }

  /// Publishes `slot_offset` back to [`Self::COMMITTED`].
  pub fn commit(&mut self, slot_offset: usize) {
    self.buffer[slot_offset] = Self::COMMITTED;
  }

  /// Verifies that no [`Self::COMMITTED`] entry contains mismatched payload bytes from two writes.
  #[must_use]
  pub fn check_no_partial_writes(&self) -> bool {
    (0..self.entry_count).all(|entry| {
      let ofs = entry * Self::ENTRY_SIZE;
      self.buffer[ofs] != Self::COMMITTED || self.buffer[ofs + 2] == self.buffer[ofs + 3]
    })
  }

  /// Verifies committed non-empty entries have valid writer sequence numbers and no duplicates.
  #[must_use]
  pub fn check_committed_records(&self, writer_counts: &[u8]) -> bool {
    for entry in 0..self.entry_count {
      let ofs = entry * Self::ENTRY_SIZE;
      if self.buffer[ofs] != Self::COMMITTED || self.buffer[ofs + 2] == 0 {
        continue;
      }
      let seq = self.buffer[ofs + 2];
      let Some(&max_seq) = writer_counts.get(usize::from(self.buffer[ofs + 1])) else {
        return false;
      };
      if seq > max_seq {
        return false;
      }
      let dup = (0..entry).any(|earlier| {
        let e = earlier * Self::ENTRY_SIZE;
        self.buffer[e] == Self::COMMITTED && self.buffer[e + 1] == self.buffer[ofs + 1] && self.buffer[e + 2] == seq
      });
      if dup {
        return false;
      }
    }
    true
  }

  /// Returns `true` when every entry slot is [`Self::COMMITTED`].
  #[must_use]
  pub fn all_records_committed(&self) -> bool {
    (0..self.entry_count).all(|entry| self.buffer[entry * Self::ENTRY_SIZE] == Self::COMMITTED)
  }
}
