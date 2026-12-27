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

//! Resizable multi-reader ring buffer (`ResizableMultiReaderRingBuffer.scala:30-185`).

use alloc::{collections::BTreeMap, vec::Vec};

use fraktor_stream_kernel_domain::buffer::RingBufferBounds;

use super::{BufferError, RingCursor};
use crate::kernel::error::StreamError;
use core::mem;

/// Power-of-two ring buffer supporting multiple independent cursors and doubling up to `max_size`.
#[derive(Debug)]
pub struct ResizableMultiReaderRingBuffer<T> {
  bounds: RingBufferBounds,
  slots: Vec<Option<T>>,
  read_ix: u64,
  write_ix: u64,
  next_cursor_id: u64,
  cursors: BTreeMap<u64, u64>,
  pos_counts: BTreeMap<u64, usize>,
}

impl<T> ResizableMultiReaderRingBuffer<T> {
  /// Creates a validated ring buffer (`0 < initial_size <= max_size <= MAX_ALLOWED_SIZE`, both
  /// powers of two).
  ///
  /// # Errors
  ///
  /// Returns [`BufferError::InvalidRingBounds`] when the sizes break these bounds.
  pub fn new(initial_size: u32, max_size: u32) -> Result<Self, BufferError> {
    let Some(bounds) = RingBufferBounds::validate(initial_size, max_size) else {
      return Err(BufferError::InvalidRingBounds { initial_size, max_size });
    };
    let cap = bounds.initial_size as usize;
    let mut slots = Vec::with_capacity(cap);
    for _ in 0..cap {
      slots.push(None);
    }
    Ok(Self {
      bounds,
      slots,
      read_ix: 0,
      write_ix: 0,
      next_cursor_id: 1,
      cursors: BTreeMap::new(),
      pos_counts: BTreeMap::new(),
    })
  }

  /// Registers a new reader cursor positioned at the current `read_ix`
  /// (`ResizableMultiReaderRingBuffer.scala:89-92`).
  #[must_use]
  pub fn init_cursor(&mut self) -> RingCursor {
    let id = self.next_cursor_id;
    self.next_cursor_id += 1;
    self.cursors.insert(id, self.read_ix);
    *self.pos_counts.entry(self.read_ix).or_insert(0) += 1;
    RingCursor::new(id)
  }

  /// Returns the current number of buffered elements (`write_ix - read_ix`).
  #[must_use]
  pub const fn len(&self) -> usize {
    (self.write_ix - self.read_ix) as usize
  }

  /// Returns `true` when `len() == 0`.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.write_ix == self.read_ix
  }

  /// Returns the current backing array capacity.
  #[must_use]
  pub fn capacity(&self) -> usize {
    self.slots.len()
  }

  /// Returns the maximum capacity.
  #[must_use]
  pub const fn max_capacity(&self) -> usize {
    self.bounds.max_size as usize
  }

  /// Returns the oldest unread index `read_ix`.
  #[must_use]
  pub const fn read_ix(&self) -> u64 {
    self.read_ix
  }

  /// Returns the next write index `write_ix`.
  #[must_use]
  pub const fn write_ix(&self) -> u64 {
    self.write_ix
  }

  /// Returns the current position of `cursor`, or `None` if removed.
  #[must_use]
  pub fn cursor_position(&self, cursor: RingCursor) -> Option<u64> {
    self.cursors.get(&cursor.id()).copied()
  }

  /// Returns the number of unread elements remaining for `cursor`.
  #[must_use]
  pub fn remaining_for(&self, cursor: RingCursor) -> usize {
    self.cursors.get(&cursor.id()).map_or(0, |&pos| (self.write_ix - pos) as usize)
  }

  /// Attempts to write `elem` into the ring buffer, doubling capacity and rebasing cursors
  /// if needed. Returns `Err(elem)` without dropping `elem` when full at `max_size`.
  ///
  /// # Errors
  /// Returns the element if the ring is full at its maximum capacity.
  pub fn try_write(&mut self, elem: T) -> Result<(), T> {
    let cap = self.slots.len();
    if self.len() == cap {
      if !RingBufferBounds::can_grow(cap as u32, self.bounds.max_size) {
        return Err(elem);
      }
      self.grow_and_rebase();
    }
    let mask = self.slots.len() - 1;
    let idx = (self.write_ix as usize) & mask;
    self.slots[idx] = Some(elem);
    self.write_ix += 1;
    Ok(())
  }

  /// Writes `elem` into the ring buffer, doubling capacity and rebasing cursors if needed.
  /// Returns `false` without modifying the buffer when full at `max_size`
  /// (`ResizableMultiReaderRingBuffer.scala:98-125`).
  pub fn write(&mut self, elem: T) -> bool {
    self.try_write(elem).is_ok()
  }

  /// Reads the next element for `cursor` and returns `(element, reclaimed_slots)` so callers
  /// holding a lock can drop reclaimed elements after releasing the lock.
  ///
  /// # Errors
  /// Returns an error if the cursor is unknown or has no element to read.
  pub fn read_reclaiming(&mut self, cursor: RingCursor) -> Result<(T, Vec<T>), StreamError>
  where
    T: Clone,
  {
    let Some(&pos) = self.cursors.get(&cursor.id()) else {
      return Err(StreamError::from_message("unknown ring buffer cursor"));
    };
    if pos >= self.write_ix {
      return Err(StreamError::from_message("NothingToReadException: cursor has caught up with write_ix"));
    }
    let mask = self.slots.len() - 1;
    let idx = (pos as usize) & mask;
    let Some(elem) = self.slots[idx].clone() else {
      return Err(StreamError::from_message("NothingToReadException: slot is empty"));
    };
    self.decrement_pos_count(pos);
    let next_pos = pos + 1;
    self.cursors.insert(cursor.id(), next_pos);
    *self.pos_counts.entry(next_pos).or_insert(0) += 1;
    let reclaimed = self.update_read_ix();
    Ok((elem, reclaimed))
  }

  /// Reads the next element for `cursor` and advances `read_ix` to the oldest active cursor.
  ///
  /// # Errors
  /// Returns an error if the cursor is unknown or has no element to read.
  pub fn read(&mut self, cursor: RingCursor) -> Result<T, StreamError>
  where
    T: Clone,
  {
    let (elem, reclaimed) = self.read_reclaiming(cursor)?;
    drop(reclaimed);
    Ok(elem)
  }

  /// Removes `cursor` and returns all reclaimed elements so callers can drop them outside locks.
  pub fn remove_cursor_reclaiming(&mut self, cursor: RingCursor) -> Vec<T> {
    if let Some(pos) = self.cursors.remove(&cursor.id()) {
      self.decrement_pos_count(pos);
    }
    self.update_read_ix()
  }

  /// Removes `cursor` and reclaims slots no longer needed by any active cursor.
  pub fn on_cursor_removed(&mut self, cursor: RingCursor) {
    let reclaimed = self.remove_cursor_reclaiming(cursor);
    drop(reclaimed);
  }

  /// Drains and returns all buffered elements so callers can drop them outside locks.
  pub fn clear_reclaiming(&mut self) -> Vec<T> {
    let mut reclaimed = Vec::with_capacity(self.len());
    let mask = self.slots.len() - 1;
    while self.read_ix < self.write_ix {
      let idx = (self.read_ix as usize) & mask;
      if let Some(elem) = self.slots[idx].take() {
        reclaimed.push(elem);
      }
      self.read_ix += 1;
    }
    self.cursors.clear();
    self.pos_counts.clear();
    reclaimed
  }

  fn decrement_pos_count(&mut self, pos: u64) {
    if let Some(count) = self.pos_counts.get_mut(&pos) {
      if *count <= 1 {
        self.pos_counts.remove(&pos);
      } else {
        *count -= 1;
      }
    }
  }

  fn grow_and_rebase(&mut self) {
    let old_cap = self.slots.len();
    let new_cap = old_cap * 2;
    let old_mask = old_cap - 1;
    let used = self.len();
    let shift = self.read_ix;

    let mut new_slots = Vec::with_capacity(new_cap);
    for offset in 0..used {
      let old_idx = ((shift + offset as u64) as usize) & old_mask;
      new_slots.push(self.slots[old_idx].take());
    }
    while new_slots.len() < new_cap {
      new_slots.push(None);
    }
    self.slots = new_slots;
    self.read_ix = 0;
    self.write_ix = used as u64;
    for pos in self.cursors.values_mut() {
      *pos -= shift;
    }
    let old_counts = mem::take(&mut self.pos_counts);
    for (pos, count) in old_counts {
      self.pos_counts.insert(pos - shift, count);
    }
  }

  fn update_read_ix(&mut self) -> Vec<T> {
    let min_pos = self.pos_counts.keys().next().copied().unwrap_or(self.write_ix);
    let mask = self.slots.len() - 1;
    let mut reclaimed = Vec::new();
    while self.read_ix < min_pos {
      let idx = (self.read_ix as usize) & mask;
      if let Some(elem) = self.slots[idx].take() {
        reclaimed.push(elem);
      }
      self.read_ix += 1;
    }
    reclaimed
  }
}
