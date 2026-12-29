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

use alloc::vec::Vec;

use fraktor_stream_domain::buffer::RingBufferBounds;

use super::{BufferError, RingCursor, RingCursors};
use crate::kernel::error::StreamError;

/// Power-of-two ring buffer supporting multiple independent cursors and doubling up to `max_size`.
///
/// As in Pekko, each reader owns its [`RingCursor`], and the owner of the readers lends them as
/// [`RingCursors`] to every call that may look at all of them.
#[derive(Debug)]
pub struct ResizableMultiReaderRingBuffer<T> {
  bounds: RingBufferBounds,
  slots: Vec<Option<T>>,
  read_ix: u64,
  write_ix: u64,
  /// Number of readers at `read_ix`, or `None` until the first scan finds it (`readersAtReadIx`, `:51-53`).
  readers_at_read_ix: Option<usize>,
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
    Ok(Self { bounds, slots, read_ix: 0, write_ix: 0, readers_at_read_ix: None })
  }

  /// Moves `cursor` to the oldest buffered element, for a reader that joins
  /// (`ResizableMultiReaderRingBuffer.scala:89-92`).
  pub fn init_cursor(&mut self, cursor: &mut impl RingCursor) {
    cursor.set_cursor(self.read_ix);
    if let Some(readers) = &mut self.readers_at_read_ix {
      *readers += 1;
    }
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

  /// Returns the number of unread elements remaining for `cursor`
  /// (`ResizableMultiReaderRingBuffer.scala:81-84`).
  #[must_use]
  pub fn remaining_for(&self, cursor: &impl RingCursor) -> usize {
    (self.write_ix - cursor.cursor()) as usize
  }

  /// Attempts to write `elem` into the ring buffer, doubling capacity and rebasing cursors
  /// if needed. Returns `Err(elem)` without dropping `elem` when full at `max_size`.
  ///
  /// # Errors
  /// Returns the element if the ring is full at its maximum capacity.
  pub fn try_write(&mut self, elem: T, cursors: &mut impl RingCursors) -> Result<(), T> {
    let cap = self.slots.len();
    if self.len() == cap {
      if !RingBufferBounds::can_grow(cap as u32, self.bounds.max_size) {
        return Err(elem);
      }
      self.grow_and_rebase(cursors);
    }
    let mask = self.slots.len() - 1;
    let idx = (self.write_ix as usize) & mask;
    self.slots[idx] = Some(elem);
    self.write_ix += 1;
    Ok(())
  }

  /// Writes `elem` into the ring buffer, doubling capacity and rebasing cursors if needed.
  /// Returns `false` without modifying the buffer when full at `max_size`
  /// (`ResizableMultiReaderRingBuffer.scala:98-123`).
  pub fn write(&mut self, elem: T, cursors: &mut impl RingCursors) -> bool {
    self.try_write(elem, cursors).is_ok()
  }

  /// Reads the next element for the reader `key` and returns `(element, reclaimed_slots)` so callers
  /// holding a lock can drop reclaimed elements after releasing the lock
  /// (`ResizableMultiReaderRingBuffer.scala:130-138`).
  ///
  /// # Errors
  /// Returns an error if `cursors` has no reader `key` or the reader has no element to read.
  pub fn read_reclaiming<C: RingCursors>(&mut self, key: C::Key, cursors: &mut C) -> Result<(T, Vec<T>), StreamError>
  where
    T: Clone,
  {
    let Some(cursor) = cursors.cursor_mut(key) else {
      return Err(StreamError::from_message("unknown ring buffer cursor"));
    };
    let pos = cursor.cursor();
    if pos >= self.write_ix {
      return Err(StreamError::from_message("NothingToReadException: cursor has caught up with write_ix"));
    }
    let mask = self.slots.len() - 1;
    let Some(elem) = self.slots[(pos as usize) & mask].clone() else {
      return Err(StreamError::from_message("NothingToReadException: slot is empty"));
    };
    cursor.set_cursor(pos + 1);
    let reclaimed = if pos == self.read_ix { self.update_read_ix(cursors) } else { Vec::new() };
    Ok((elem, reclaimed))
  }

  /// Reads the next element for the reader `key` and advances `read_ix` to the oldest reader.
  ///
  /// # Errors
  /// Returns an error if `cursors` has no reader `key` or the reader has no element to read.
  pub fn read<C: RingCursors>(&mut self, key: C::Key, cursors: &mut C) -> Result<T, StreamError>
  where
    T: Clone,
  {
    let (elem, reclaimed) = self.read_reclaiming(key, cursors)?;
    drop(reclaimed);
    Ok(elem)
  }

  /// Reclaims the slots that only `removed` still needed, and returns their elements so callers can
  /// drop them outside locks. Call it after `removed` has left `cursors`
  /// (`ResizableMultiReaderRingBuffer.scala:140-143`).
  pub fn remove_cursor_reclaiming(&mut self, removed: &impl RingCursor, cursors: &mut impl RingCursors) -> Vec<T> {
    if removed.cursor() == self.read_ix {
      self.update_read_ix(cursors)
    } else {
      Vec::new()
    }
  }

  /// Reclaims the slots that only `removed` still needed. Call it after `removed` has left `cursors`.
  pub fn on_cursor_removed(&mut self, removed: &impl RingCursor, cursors: &mut impl RingCursors) {
    let reclaimed = self.remove_cursor_reclaiming(removed, cursors);
    drop(reclaimed);
  }

  /// Drains and returns all buffered elements so callers can drop them outside locks. Every reader
  /// has caught up afterwards.
  pub fn clear_reclaiming(&mut self, cursors: &mut impl RingCursors) -> Vec<T> {
    cursors.for_each_cursor(|cursor| cursor.set_cursor(self.write_ix));
    self.readers_at_read_ix = None;
    self.reclaim_until(self.write_ix)
  }

  fn grow_and_rebase(&mut self, cursors: &mut impl RingCursors) {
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
    cursors.for_each_cursor(|cursor| cursor.set_cursor(cursor.cursor() - shift));
  }

  /// A reader has left `read_ix` (`ResizableMultiReaderRingBuffer.scala:145-165`).
  ///
  /// Only the last reader that leaves can free elements. A scan at each step of each reader would
  /// make the broadcast of one element to N equally paced readers O(N^2).
  fn update_read_ix(&mut self, cursors: &mut impl RingCursors) -> Vec<T> {
    if let Some(readers) = self.readers_at_read_ix.as_mut().filter(|readers| **readers > 1) {
      *readers -= 1;
      return Vec::new();
    }
    let mut oldest = self.write_ix;
    let mut readers = 0;
    cursors.for_each_cursor(|cursor| {
      let pos = cursor.cursor();
      if pos < oldest {
        oldest = pos;
        readers = 1;
      } else if pos == oldest {
        readers += 1;
      }
    });
    self.readers_at_read_ix = Some(readers);
    self.reclaim_until(oldest)
  }

  fn reclaim_until(&mut self, index: u64) -> Vec<T> {
    let mask = self.slots.len() - 1;
    let mut reclaimed = Vec::new();
    while self.read_ix < index {
      reclaimed.extend(self.slots[(self.read_ix as usize) & mask].take());
      self.read_ix += 1;
    }
    reclaimed
  }
}
