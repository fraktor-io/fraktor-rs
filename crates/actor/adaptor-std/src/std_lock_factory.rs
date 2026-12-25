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

//! The std lock for the kernel's lock port.

use std::hint;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Condvar, Mutex, PoisonError};

use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};

#[cfg(test)]
#[path = "std_lock_factory_test.rs"]
mod tests;

/// Makes locks that put a thread waiting for them to sleep.
///
/// A thread pool with more threads than cores needs a lock like this: a
/// spinning waiter keeps the holder from running. A free lock is taken with
/// one atomic operation, as a spin lock is. A taken one is tried a bounded
/// number of times, and then the waiter sleeps on a `Condvar` until the holder
/// lets the lock go. Only the standard library is used, so that no dependency
/// is added. The protocol is specified in
/// `specs/impl/std_raw_lock_impl.qnt`.
#[derive(Clone, Copy, Debug, Default)]
pub struct StdLockFactory;

impl LockFactory for StdLockFactory {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(StdRawLock::new())
  }
}

/// No one holds the lock.
const FREE: u8 = 0;
/// A thread holds the lock, and no thread sleeps for it.
const HELD: u8 = 1;
/// A thread holds the lock, and a thread may sleep for it.
const CONTENDED: u8 = 2;
/// How many times a waiter tries a taken lock before it sleeps.
const SPINS: u32 = 100;

struct StdRawLock {
  state: AtomicU8,
  sleepers: Mutex<()>,
  wake: Condvar,
}

impl StdRawLock {
  const fn new() -> Self {
    Self { state: AtomicU8::new(FREE), sleepers: Mutex::new(()), wake: Condvar::new() }
  }

  fn try_take(&self) -> bool {
    self.state.compare_exchange(FREE, HELD, Ordering::Acquire, Ordering::Relaxed).is_ok()
  }

  fn take(&self) {
    if self.try_take() {
      return;
    }
    for _ in 0..SPINS {
      hint::spin_loop();
      if self.state.load(Ordering::Relaxed) == FREE && self.try_take() {
        return;
      }
    }
    // A waiter marks the lock contended while it holds `sleepers`, and keeps
    // holding it until `wait` lets it go; `wake_sleeper` takes `sleepers`
    // before it wakes anyone, so it never wakes before the waiter sleeps.
    let mut sleepers = self.sleepers.lock().unwrap_or_else(PoisonError::into_inner);
    while self.state.swap(CONTENDED, Ordering::Acquire) != FREE {
      sleepers = self.wake.wait(sleepers).unwrap_or_else(PoisonError::into_inner);
    }
  }

  #[inline]
  fn let_go(&self) {
    if self.state.swap(FREE, Ordering::Release) == CONTENDED {
      self.wake_sleeper();
    }
  }

  // Out of line, so that a release that no one waits for does not pay for
  // the calls in here (#2379).
  #[cold]
  #[inline(never)]
  fn wake_sleeper(&self) {
    drop(self.sleepers.lock().unwrap_or_else(PoisonError::into_inner));
    self.wake.notify_one();
  }
}

/// Lets the lock go when the section returns or unwinds.
struct Held<'a>(&'a StdRawLock);

impl Drop for Held<'_> {
  fn drop(&mut self) {
    self.0.let_go();
  }
}

// SAFETY: `state` leaves `FREE` only through a compare-and-set or a swap that
// reads `FREE`, so one thread at a time holds the lock and runs `section` once
// under it. Taking it is an acquire and letting it go a release. Taking it
// again on the same thread sleeps forever and never enters, and trying it
// there fails. `Held` lets it go when `section` unwinds. `sleepers` guards no
// value, so its poison is ignored. `try_acquire` takes the lock with the same
// compare-and-set and `release` lets it go with the same swap, so the lock is
// held in between as it is in a section.
unsafe impl RawLock for StdRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.take();
    let _held = Held(self);
    section();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    if !self.try_take() {
      return false;
    }
    let _held = Held(self);
    section();
    true
  }

  fn try_acquire(&self) -> Result<(), AcquireRefusal> {
    if self.try_take() {
      Ok(())
    } else {
      Err(AcquireRefusal::Held)
    }
  }

  unsafe fn release(&self) {
    self.let_go();
  }
}
