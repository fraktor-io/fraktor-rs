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

//! A slot that takes one value, once, without a lock and without a wait.

use alloc::boxed::Box;
use core::marker::PhantomData;
use core::ptr;

use portable_atomic::{AtomicPtr, Ordering};

use super::Arc;

#[cfg(test)]
#[path = "set_once_test.rs"]
mod tests;

/// A slot that takes one value, once.
///
/// Nobody waits for the slot. A setter makes its value before it calls
/// [`set`](Self::set), so one that is slow, or that panics, holds up nobody.
/// The price is that two setters can each make a value, and the one that
/// comes second gets its own back. A value that must not be made twice needs
/// one owner that makes it.
pub(crate) struct SetOnce<T> {
  /// `AtomicPtr<T>` keeps the slot invariant in `T`, which `set` through a
  /// shared slot needs: a slot for a `&'static str` that passed as one for a
  /// shorter borrow would take a value that dies while the slot lends it.
  value: AtomicPtr<T>,
  /// An `AtomicPtr<T>` crosses threads whatever `T` is. The slot lends `&T`
  /// to every context and drops the value in any of them, so it may cross
  /// threads only where an `Arc<T>` may. For moving the slot alone, `T: Send`
  /// would do: this also asks for `T: Sync`.
  shared_as: PhantomData<Arc<T>>,
}

impl<T> SetOnce<T> {
  /// Creates an empty slot, in a `static` too.
  pub(crate) const fn new() -> Self {
    Self { value: AtomicPtr::new(ptr::null_mut()), shared_as: PhantomData }
  }

  /// Puts `value` into the slot and lends it, or hands `value` back when the
  /// slot has one. Either way this takes one step.
  pub(crate) fn set(&self, value: Box<T>) -> Result<&T, Box<T>> {
    let value = Box::into_raw(value);
    // `Release` lets a context that finds the pointer read what this one
    // wrote to make the value.
    match self.value.compare_exchange(ptr::null_mut(), value, Ordering::Release, Ordering::Relaxed) {
      // SAFETY: `value` came from a box. The slot has it now and frees it only
      // in its own drop, which cannot run while `self` is borrowed.
      | Ok(_) => Ok(unsafe { &*value }),
      // SAFETY: `value` came from a box, and the slot did not take it.
      | Err(_) => Err(unsafe { Box::from_raw(value) }),
    }
  }

  /// Lends the value of the slot, or returns `None` while it is empty.
  pub(crate) fn get(&self) -> Option<&T> {
    // SAFETY: the pointer is null or came from a box in `set`, before this
    // `Acquire` read. The slot frees it only in its own drop, which cannot run
    // while `self` is borrowed.
    unsafe { self.value.load(Ordering::Acquire).as_ref() }
  }
}

impl<T> Drop for SetOnce<T> {
  fn drop(&mut self) {
    // Whoever hands out the `&mut self` orders every `set` before this.
    let value = self.value.load(Ordering::Relaxed);
    if !value.is_null() {
      // SAFETY: `value` came from a box in `set`, and nobody borrows the slot.
      drop(unsafe { Box::from_raw(value) });
    }
  }
}
