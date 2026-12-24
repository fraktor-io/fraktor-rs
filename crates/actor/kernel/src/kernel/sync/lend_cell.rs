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

//! A value that one reader at a time has, and that is taken out once.

use core::cell::UnsafeCell;
use core::hint;
use core::time::Duration;

use fraktor_actor_port::execution_host;
use portable_atomic::{AtomicU8, Ordering};

use super::{Arc, Lent, WaiterList};

#[cfg(test)]
#[path = "lend_cell_test.rs"]
mod tests;

/// The value is in the cell, and nobody has it.
const INSIDE: u8 = 0;
/// A reader has the value and gives it back.
const LENT: u8 = 1;
/// The value was taken out for good, or there never was one.
const EMPTY: u8 = 2;

/// The longest single sleep, as a host's clock may not take a longer one. A
/// sleep that ends without a wake goes on at once.
const LONGEST_SLEEP: Duration = Duration::from_secs(1);

/// A value that contexts read one after the other, until one takes it out.
///
/// Many contexts hold the cell and none of them may assume that the value is
/// `Sync`, so only one at a time has it. No lock is held meanwhile: the reader
/// runs its own code on the value for as long as it likes. Taking and lending
/// are one compare-and-set as long as nobody else has the value.
///
/// A context that finds the value lent sleeps on a signal of its execution
/// host until the reader gives it back. On a host without such a signal it
/// spins. A reader that asks the same cell again while it has the value waits
/// for itself and never returns.
pub struct LendCell<T> {
  state: AtomicU8,
  waiters: WaiterList,
  value: UnsafeCell<Option<T>>,
}

// SAFETY: a context reaches the value only once it has moved the state away
// from `INSIDE`, which one context at a time can do. So the value goes from
// one context to the next and is never shared, and `T: Send` is enough.
unsafe impl<T: Send> Sync for LendCell<T> {}

impl<T> LendCell<T> {
  /// Puts `value` into a cell.
  pub const fn new(value: T) -> Self {
    Self { state: AtomicU8::new(INSIDE), waiters: WaiterList::new(), value: UnsafeCell::new(Some(value)) }
  }

  /// Returns a cell whose value has been taken already.
  #[must_use]
  pub const fn empty() -> Self {
    Self { state: AtomicU8::new(EMPTY), waiters: WaiterList::new(), value: UnsafeCell::new(None) }
  }

  /// Takes the value out for good, once no reader has it. Returns `None` when
  /// it has been taken already.
  pub fn take(&self) -> Option<T> {
    if !self.claim(EMPTY) {
      return None;
    }
    // SAFETY: this context has claimed the value, and an empty cell is never
    // claimed again.
    unsafe { (*self.value.get()).take() }
  }

  /// Lends the value, once no other reader has it. Returns `None` when it has
  /// been taken.
  pub fn lend(&self) -> Option<Lent<'_, T>> {
    self.claim(LENT).then(|| Lent::new(self))
  }

  /// Returns the value that the caller has claimed.
  ///
  /// # Safety
  ///
  /// The caller has claimed the value as `LENT` and has not given it back, and
  /// does not do so while it uses the reference.
  pub(super) unsafe fn claimed(&self) -> &T {
    // SAFETY: the claim keeps every other context away from the value.
    let value = unsafe { &*self.value.get() };
    value.as_ref().expect("a lent value stays in its cell")
  }

  /// Ends the caller's `LENT` claim and wakes whoever waits for the value.
  pub(super) fn give_back(&self) {
    // `Release` hands what this context did with the value to the next one.
    self.state.store(INSIDE, Ordering::Release);
    self.waiters.wake_all();
  }

  /// Moves the value from `INSIDE` to `next`, and returns whether there was
  /// one.
  fn claim(&self, next: u8) -> bool {
    self.try_claim(next).unwrap_or_else(|| self.wait_to_claim(next))
  }

  /// As [`claim`](Self::claim), or returns `None` when a reader has the value.
  fn try_claim(&self, next: u8) -> Option<bool> {
    match self.state.compare_exchange(INSIDE, next, Ordering::Acquire, Ordering::Relaxed) {
      | Ok(_) => Some(true),
      | Err(EMPTY) => Some(false),
      | Err(_) => None,
    }
  }

  #[cold]
  fn wait_to_claim(&self, next: u8) -> bool {
    let signal = execution_host().new_wait_signal().map(Arc::from);
    loop {
      if let Some(signal) = &signal {
        self.waiters.add(Arc::clone(signal));
      }
      if let Some(claimed) = self.try_claim(next) {
        return claimed;
      }
      match &signal {
        | Some(signal) => while !signal.wait(LONGEST_SLEEP) {},
        | None => hint::spin_loop(),
      }
    }
  }
}
