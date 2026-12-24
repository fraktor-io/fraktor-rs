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

//! Tests for what [`RawLock`](super::RawLock) does for a lock that writes
//! only the closed sections.

use core::cell::Cell;
use core::sync::atomic::{AtomicBool, Ordering};

use super::RawLock;
use crate::sync::AcquireRefusal;

/// A lock that writes only what every lock must.
struct ClosedSections(AtomicBool);

// SAFETY: the flag lets one section run at a time, each is run once, and the
// guard clears the flag when the section returns or unwinds.
unsafe impl RawLock for ClosedSections {
  fn lock(&self, section: &mut dyn FnMut()) {
    assert!(self.try_lock(section), "the tests take a free lock only");
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    if self.0.swap(true, Ordering::Acquire) {
      return false;
    }
    let _held = Held(&self.0);
    section();
    true
  }
}

struct Held<'a>(&'a AtomicBool);

impl Drop for Held<'_> {
  fn drop(&mut self) {
    self.0.store(false, Ordering::Release);
  }
}

#[test]
fn a_lock_of_closed_sections_takes_nothing_in_try_acquire() {
  let lock: &dyn RawLock = &ClosedSections(AtomicBool::new(false));
  let ran = Cell::new(false);

  let taken = lock.try_acquire();

  assert_eq!(taken, Err(AcquireRefusal::SectionsOnly), "the default never takes the lock");
  assert!(lock.try_lock(&mut || ran.set(true)), "the lock is still free");
  assert!(ran.get());
}

#[test]
#[should_panic(expected = "a `RawLock` that takes the lock in `try_acquire` must also write `release`")]
fn the_default_release_says_what_the_lock_is_missing() {
  /// A lock that takes in `try_acquire` and forgets the other half.
  struct HalfWritten(ClosedSections);

  // SAFETY: the sections are those of `ClosedSections`. `try_acquire` takes
  // the same flag, and nothing clears it, because `release` is missing.
  unsafe impl RawLock for HalfWritten {
    fn lock(&self, section: &mut dyn FnMut()) {
      self.0.lock(section);
    }

    fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
      self.0.try_lock(section)
    }

    fn try_acquire(&self) -> Result<(), AcquireRefusal> {
      if self.0 .0.swap(true, Ordering::Acquire) {
        return Err(AcquireRefusal::Held);
      }
      Ok(())
    }
  }

  let lock = HalfWritten(ClosedSections(AtomicBool::new(false)));
  assert_eq!(lock.try_acquire(), Ok(()));
  // SAFETY: the line above took the lock, and nothing has released it.
  unsafe { lock.release() };
}
