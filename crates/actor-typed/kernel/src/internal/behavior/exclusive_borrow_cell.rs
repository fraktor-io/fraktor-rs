// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Non-blocking exclusive access to a behavior's mutable state.

use core::{
  cell::UnsafeCell,
  sync::atomic::{AtomicBool, Ordering},
};

use super::ExclusiveBorrowGuard;
use crate::behavior::ReentrantBehaviorBorrowError;

#[cfg(test)]
#[path = "exclusive_borrow_cell_test.rs"]
mod tests;

/// A nested interpreter must fail immediately, since the outer call cannot
/// release its state until the nested one returns.
pub(crate) struct ExclusiveBorrowCell<S> {
  borrowed: AtomicBool,
  value: UnsafeCell<S>,
}

// SAFETY: Only the successful claimant can access the value. Its release
// synchronizes with the next acquire, so S can move between threads without
// ever being shared. UnsafeCell already makes the cell Send when S is Send.
unsafe impl<S: Send> Sync for ExclusiveBorrowCell<S> {}

impl<S> ExclusiveBorrowCell<S> {
  pub(super) const fn new(state: S) -> Self {
    Self { borrowed: AtomicBool::new(false), value: UnsafeCell::new(state) }
  }

  pub(super) fn try_borrow_mut(&self) -> Result<ExclusiveBorrowGuard<'_, S>, ReentrantBehaviorBorrowError> {
    self
      .borrowed
      .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
      .map_err(|_| ReentrantBehaviorBorrowError::new())?;
    // SAFETY: The successful exchange gives this guard the only claim.
    Ok(unsafe { ExclusiveBorrowGuard::new(self) })
  }

  pub(super) const fn value_ptr(&self) -> *mut S {
    self.value.get()
  }

  /// # Safety
  /// Only the active guard may release its claim, after its last access to S.
  pub(super) unsafe fn release(&self) {
    self.borrowed.store(false, Ordering::Release);
  }
}
