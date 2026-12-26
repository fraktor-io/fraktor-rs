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

//! Fixed-size ring buffer (`PowerOfTwoFixedSizeBuffer` & `ModuloFixedSizeBuffer`, `Buffers.scala:56-148`).

use alloc::vec::Vec;

use fraktor_stream_kernel_domain::buffer::{BufferAllocationKind, ModuloRebase};

use super::{BufferError, StreamBuffer};
use crate::kernel::error::StreamError;

/// Fixed-capacity ring buffer supporting both power-of-two masking and modulo rebase.
#[derive(Debug)]
pub struct FixedSizeBuffer<T> {
  kind: BufferAllocationKind,
  capacity: usize,
  mask: usize,
  slots: Vec<Option<T>>,
  read_idx: u64,
  write_idx: u64,
  rebase_threshold: u64,
}

impl<T: Send> FixedSizeBuffer<T> {
  /// Creates a fixed-size buffer with the given `capacity` (`>= 1`).
  ///
  /// # Errors
  ///
  /// Returns [`BufferError::ZeroSize`] when `capacity` is zero.
  pub fn new(capacity: usize) -> Result<Self, BufferError> {
    if capacity == 0 {
      return Err(BufferError::ZeroSize);
    }
    let is_pow2 = capacity.is_power_of_two();
    let kind = if is_pow2 { BufferAllocationKind::PowerOfTwoFixed } else { BufferAllocationKind::ModuloFixed };
    let mut slots = Vec::with_capacity(capacity);
    for _ in 0..capacity {
      slots.push(None);
    }
    Ok(Self { kind, capacity, mask: capacity - 1, slots, read_idx: 0, write_idx: 0, rebase_threshold: i32::MAX as u64 })
  }

  /// Overrides the modulo rebase threshold (used to test wrap-around near `i32::MAX`).
  pub fn set_rebase_threshold(&mut self, threshold: u64) {
    self.rebase_threshold = threshold;
  }

  /// Returns the current internal `read_idx` cursor.
  #[must_use]
  pub const fn read_idx(&self) -> u64 {
    self.read_idx
  }

  /// Returns the current internal `write_idx` cursor.
  #[must_use]
  pub const fn write_idx(&self) -> u64 {
    self.write_idx
  }

  /// Fast-forwards internal indices (used to exercise wrap-around protection in tests).
  pub fn advance_indices_for_wrap_test(&mut self, offset_multiple_of_cap: u64) {
    self.read_idx = self.read_idx.saturating_add(offset_multiple_of_cap);
    self.write_idx = self.write_idx.saturating_add(offset_multiple_of_cap);
  }

  fn slot_index(&self, idx: u64) -> usize {
    match self.kind {
      | BufferAllocationKind::PowerOfTwoFixed => (idx as usize) & self.mask,
      | BufferAllocationKind::ModuloFixed | BufferAllocationKind::Bounded => (idx % (self.capacity as u64)) as usize,
    }
  }

  fn maybe_rebase(&mut self) {
    if self.kind == BufferAllocationKind::ModuloFixed && self.read_idx > self.rebase_threshold {
      if let Some(shift) = ModuloRebase::compute_shift(self.rebase_threshold, self.capacity as u64) {
        if let Some(rebased) = ModuloRebase::rebase_indices(self.read_idx, self.write_idx, shift) {
          self.read_idx = rebased.read_idx;
          self.write_idx = rebased.write_idx;
        }
      }
    }
  }
}

impl<T: Send> StreamBuffer<T> for FixedSizeBuffer<T> {
  fn allocation_kind(&self) -> BufferAllocationKind {
    self.kind
  }

  fn is_empty(&self) -> bool {
    self.read_idx == self.write_idx
  }

  fn is_full(&self) -> bool {
    self.used() == self.capacity
  }

  fn used(&self) -> usize {
    (self.write_idx - self.read_idx) as usize
  }

  fn capacity(&self) -> usize {
    self.capacity
  }

  fn enqueue(&mut self, elem: T) -> Result<(), StreamError> {
    if self.is_full() {
      return Err(StreamError::from_message("FixedSizeBuffer is full"));
    }
    let idx = self.slot_index(self.write_idx);
    self.slots[idx] = Some(elem);
    self.write_idx += 1;
    Ok(())
  }

  fn dequeue(&mut self) -> Option<T> {
    if self.is_empty() {
      return None;
    }
    let idx = self.slot_index(self.read_idx);
    let elem = self.slots[idx].take();
    self.read_idx += 1;
    self.maybe_rebase();
    elem
  }

  fn peek(&self) -> Option<&T> {
    if self.is_empty() {
      return None;
    }
    let idx = self.slot_index(self.read_idx);
    self.slots[idx].as_ref()
  }

  fn drop_head(&mut self) {
    if !self.is_empty() {
      let idx = self.slot_index(self.read_idx);
      let dropped = self.slots[idx].take();
      drop(dropped);
      self.read_idx += 1;
      self.maybe_rebase();
    }
  }

  fn drop_tail(&mut self) {
    if !self.is_empty() {
      self.write_idx -= 1;
      let idx = self.slot_index(self.write_idx);
      let dropped = self.slots[idx].take();
      drop(dropped);
    }
  }

  fn clear(&mut self) {
    while !self.is_empty() {
      self.drop_head();
    }
  }
}
