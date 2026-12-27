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

//! Closed-section lock cell for stream island boundaries (`stream-port-plan.md` §2.15, L1).

use alloc::boxed::Box;
use core::cell::UnsafeCell;

use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};

#[cfg(test)]
#[path = "lock_cell_test.rs"]
mod tests;

/// A [`RawLock`] taken with `try_acquire`. Dropping it lets the lock go, when the section returns
/// and when it unwinds.
struct Acquired<'a>(&'a dyn RawLock);

impl Drop for Acquired<'_> {
  #[inline]
  fn drop(&mut self) {
    // SAFETY: only `LockCell::with` makes this value, right after `try_acquire` took the lock, and
    // only this drop lets it go, in the context that took it.
    unsafe { self.0.release() };
  }
}

/// A value guarded by a [`RawLock`], accessed exclusively inside [`with`](Self::with).
///
/// No callbacks or external drops may run inside the critical section; callers move
/// values out of `with` and invoke callbacks after the lock is released.
///
/// A lock that offers `RawLock::try_acquire` is taken with it while it is free, and the section runs
/// without a `dyn` call around it. A lock that is held, or that only runs closed sections, runs the
/// section in one.
pub struct LockCell<T> {
  lock: Box<dyn RawLock>,
  value: UnsafeCell<T>,
}

// SAFETY: `LockCell` serializes all access to `value` through `lock` (`RawLock: Send + Sync`).
unsafe impl<T: Send> Send for LockCell<T> {}
// SAFETY: `LockCell` never exposes `&T` or `&mut T` outside `lock`'s critical section.
unsafe impl<T: Send> Sync for LockCell<T> {}

impl<T> LockCell<T> {
  /// Creates a new `LockCell` using the default `SpinLockFactory`.
  #[must_use]
  pub fn new(value: T) -> Self {
    let factory = SpinLockFactory;
    Self { lock: factory.new_lock(), value: UnsafeCell::new(value) }
  }

  /// Creates a new `LockCell` backed by a caller-supplied [`RawLock`].
  #[must_use]
  pub fn with_lock(lock: Box<dyn RawLock>, value: T) -> Self {
    Self { lock, value: UnsafeCell::new(value) }
  }

  /// Runs `section` with exclusive access to the inner value and returns its result.
  ///
  /// # Panics
  /// Panics if the lock returns without running the critical section.
  pub fn with<R>(&self, section: impl FnOnce(&mut T) -> R) -> R {
    match self.lock.try_acquire() {
      | Ok(()) => {
        let _acquired = Acquired(&*self.lock);
        // SAFETY: `_acquired` holds the lock, so no other context reaches the value and no other
        // reference to it exists until `section` has ended.
        section(unsafe { &mut *self.value.get() })
      },
      | Err(refusal) => self.with_section(refusal, section),
    }
  }

  /// Runs `section` in a closed section of the lock, after `try_acquire` returned `refusal`.
  ///
  /// `lock` may put its caller to sleep, so it is only called for a lock that was found held:
  /// `SectionsOnly` does not say whether the lock is free, and `try_lock` answers that first.
  #[cold]
  #[inline(never)]
  fn with_section<R>(&self, refusal: AcquireRefusal, section: impl FnOnce(&mut T) -> R) -> R {
    let mut section = Some(section);
    let mut result = None;
    let mut run_once = || {
      if let Some(run) = section.take() {
        // SAFETY: `self.lock` guarantees mutual exclusion for the duration of this closure.
        let inner = unsafe { &mut *self.value.get() };
        result = Some(run(inner));
      }
    };
    if refusal != AcquireRefusal::SectionsOnly || !self.lock.try_lock(&mut run_once) {
      self.lock.lock(&mut run_once);
    }
    match result {
      | Some(value) => value,
      | None => panic!("RawLock::lock must invoke its critical section once"),
    }
  }
}
