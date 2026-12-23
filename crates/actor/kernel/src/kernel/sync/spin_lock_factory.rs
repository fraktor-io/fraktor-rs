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

//! The kernel's default lock: a spin lock.

use alloc::boxed::Box;
use core::mem;

use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};

#[cfg(test)]
#[path = "spin_lock_factory_test.rs"]
mod tests;

/// Makes spin locks.
///
/// This is the kernel's default for a system that one thread drives, where
/// nobody waits for a lock. A thread pool with
/// more threads than cores, or an embedded target where an interrupt may take
/// the same lock, needs the adaptor's lock instead: a spinning thread keeps
/// the holder from running.
#[derive(Clone, Copy, Debug, Default)]
pub struct SpinLockFactory;

impl LockFactory for SpinLockFactory {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(SpinRawLock::new())
  }
}

pub(crate) struct SpinRawLock(spin::Mutex<()>);

impl SpinRawLock {
  pub(super) const fn new() -> Self {
    Self(spin::Mutex::new(()))
  }
}

// SAFETY: `spin::Mutex` lets one guard live at a time and runs `section` once
// under it. Taking it is an acquire and dropping the guard a release. Taking it again
// on the same thread spins forever and never enters, and trying it there fails. The guard is dropped when `section` unwinds, which unlocks, and a
// spin lock has no poisoning. `try_acquire` takes the same mutex and forgets
// the guard, so the mutex stays locked until `release` unlocks it, as
// dropping the guard would.
unsafe impl RawLock for SpinRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock();
    section();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let Some(_guard) = self.0.try_lock() else {
      return false;
    };
    section();
    true
  }

  #[inline]
  fn try_acquire(&self) -> Result<(), AcquireRefusal> {
    self.0.try_lock().map(mem::forget).ok_or(AcquireRefusal::Held)
  }

  #[inline]
  unsafe fn release(&self) {
    // SAFETY: the caller took the lock with `try_acquire`, which forgot the
    // guard, and has not released it since, so the mutex is locked and no
    // guard of it lives.
    unsafe { self.0.force_unlock() };
  }
}
