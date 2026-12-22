// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The counter that hands out identifiers on targets without 64-bit atomics.
//!
//! The counter keeps its value in a [`Cell`] that only code inside a critical
//! section touches, so an interrupt that is held off by the section cannot
//! observe or reuse a value halfway through an update. The section is
//! provided by the final binary, through the `critical-section` crate: this
//! module only enters and leaves it.

use core::cell::Cell;

#[cfg(test)]
#[path = "id_allocator_test.rs"]
mod tests;

/// A counter that hands out the value it held before each update.
///
/// One counter exists for each purpose, as a static that the purpose's
/// module owns. The counter is created with the value its first allocation
/// hands out.
pub(crate) struct IdAllocator {
  counter: critical_section::Mutex<Cell<u64>>,
}

impl IdAllocator {
  /// Creates a counter whose first allocation hands out `initial`.
  pub(crate) const fn new(initial: u64) -> Self {
    Self { counter: critical_section::Mutex::new(Cell::new(initial)) }
  }

  /// Hands out the current value and advances the counter by one.
  ///
  /// # Panics
  ///
  /// Panics when the counter already holds `u64::MAX`, after the critical
  /// section has been left, leaving the counter at `u64::MAX`.
  pub(crate) fn next(&self) -> u64 {
    match self.take_checked() {
      | Some(value) => value,
      | None => panic!("identifier allocation exhausted: {}", u64::MAX),
    }
  }

  /// Hands out the current value for a new list and advances the counter.
  ///
  /// # Panics
  ///
  /// Panics with the list counter's established message when the counter
  /// already holds `u64::MAX`, after the critical section has been left,
  /// leaving the counter at `u64::MAX`.
  pub(crate) fn next_list(&self) -> u64 {
    match self.take_checked() {
      | Some(value) => value,
      | None => panic!("fewer than 2^64 lists are created: {}", u64::MAX),
    }
  }

  fn take_checked(&self) -> Option<u64> {
    critical_section::with(|token| {
      let cell = self.counter.borrow(token);
      let value = cell.get();
      match value.checked_add(1) {
        | Some(next) => {
          cell.set(next);
          Some(value)
        },
        | None => None,
      }
    })
  }
}
