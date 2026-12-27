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
use fraktor_actor_port::sync::{LockFactory, RawLock};

/// A value guarded by a [`RawLock`], accessed exclusively inside [`with`](Self::with).
///
/// No callbacks or external drops may run inside the critical section; callers move
/// values out of `with` and invoke callbacks after the lock is released.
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
    let mut section = Some(section);
    let mut result = None;
    self.lock.lock(&mut || {
      if let Some(run) = section.take() {
        // SAFETY: `self.lock` guarantees mutual exclusion for the duration of this closure.
        let inner = unsafe { &mut *self.value.get() };
        result = Some(run(inner));
      }
    });
    match result {
      | Some(value) => value,
      | None => panic!("RawLock::lock must invoke its critical section once"),
    }
  }
}
