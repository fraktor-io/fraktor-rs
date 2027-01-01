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

//! Counts what a test asks the real allocator for.
//!
//! A test binary has one global allocator, so the kernel's unit tests share
//! this one. It hands every request to [`System`] unchanged and counts only on
//! a thread that is inside [`measure_allocations`], so tests that run at the
//! same time do not see each other's requests.

use core::cell::Cell;
use std::alloc::{GlobalAlloc, Layout, System};
use std::thread_local;

/// The requests of one thread within a measured operation.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct AllocationCounts {
  pub(crate) alloc: usize,
  pub(crate) zeroed: usize,
  pub(crate) realloc: usize,
  pub(crate) dealloc: usize,
  pub(crate) bytes: usize,
  /// The size of the largest single request.
  pub(crate) largest: usize,
}

impl AllocationCounts {
  pub(crate) fn add(&mut self, counts: Self) {
    self.alloc += counts.alloc;
    self.zeroed += counts.zeroed;
    self.realloc += counts.realloc;
    self.dealloc += counts.dealloc;
    self.bytes += counts.bytes;
    self.largest = self.largest.max(counts.largest);
  }

  fn request(&mut self, size: usize) {
    self.bytes += size;
    self.largest = self.largest.max(size);
  }
}

thread_local! {
  static ACTIVE: Cell<Option<AllocationCounts>> = const { Cell::new(None) };
}

fn track(update: impl FnOnce(&mut AllocationCounts)) {
  let _ = ACTIVE.try_with(|counter| {
    if let Some(mut counts) = counter.get() {
      update(&mut counts);
      counter.set(Some(counts));
    }
  });
}

struct CountingSystem;

// SAFETY: the wrapper forwards pointers and layouts to System unmodified.
unsafe impl GlobalAlloc for CountingSystem {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    track(|counts| {
      counts.alloc += 1;
      counts.request(layout.size());
    });
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    track(|counts| {
      counts.zeroed += 1;
      counts.request(layout.size());
    });
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    track(|counts| {
      counts.realloc += 1;
      counts.request(new_size);
    });
    unsafe { System.realloc(ptr, layout, new_size) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    track(|counts| counts.dealloc += 1);
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static ALLOCATOR: CountingSystem = CountingSystem;

/// Runs `operation` and returns its value with the requests this thread made
/// meanwhile.
pub(crate) fn measure_allocations<T>(operation: impl FnOnce() -> T) -> (T, AllocationCounts) {
  ACTIVE.with(|counter| counter.set(Some(AllocationCounts::default())));
  let value = operation();
  (value, ACTIVE.with(|counter| counter.take().unwrap()))
}
