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

//! Unit tests for [`LockCell`](super::LockCell) on both kinds of lock: one that is taken and
//! released in two calls, and one that only runs closed sections.

use alloc::boxed::Box;
use core::any::Any;
use std::{panic, sync::Mutex, thread, vec, vec::Vec};

use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};

use super::LockCell;
use crate::kernel::sync::Arc;

type Calls = Arc<Mutex<Vec<&'static str>>>;

/// How a [`ScriptedLock`] answers the first question of a caller.
#[derive(Clone, Copy)]
enum Script {
  /// `try_acquire` takes the lock.
  Free,
  /// `try_acquire` finds the lock held; it is free again when `lock` is called.
  Held,
  /// The lock only runs closed sections, and it is free.
  SectionsOnlyFree,
  /// The lock only runs closed sections; `try_lock` finds it held, and it is free again when `lock`
  /// is called.
  SectionsOnlyHeld,
}

/// A spin lock that logs each call and refuses it as its script says.
struct ScriptedLock {
  raw: Box<dyn RawLock>,
  script: Script,
  calls: Calls,
}

impl ScriptedLock {
  fn new_cell(script: Script) -> (LockCell<i32>, Calls) {
    let calls = Calls::default();
    let lock = Self { raw: SpinLockFactory.new_lock(), script, calls: calls.clone() };
    (LockCell::with_lock(Box::new(lock), 1), calls)
  }

  fn log(&self, call: &'static str) {
    self.calls.lock().unwrap().push(call);
  }
}

// SAFETY: every section and every taken lock is one of `raw`, which keeps the contract; the script
// only adds refusals, which run nothing.
unsafe impl RawLock for ScriptedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.log("lock");
    self.raw.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.log("try_lock");
    !matches!(self.script, Script::SectionsOnlyHeld) && self.raw.try_lock(section)
  }

  fn try_acquire(&self) -> Result<(), AcquireRefusal> {
    self.log("try_acquire");
    match self.script {
      | Script::Free => self.raw.try_acquire(),
      | Script::Held => Err(AcquireRefusal::Held),
      | Script::SectionsOnlyFree | Script::SectionsOnlyHeld => Err(AcquireRefusal::SectionsOnly),
    }
  }

  unsafe fn release(&self) {
    self.log("release");
    // SAFETY: the caller took the lock with `try_acquire`, which took `raw`.
    unsafe { self.raw.release() };
  }
}

/// Adds 1 to the value of a cell on a lock with `script`, and returns the calls that the lock got.
fn calls_of(script: Script) -> Vec<&'static str> {
  let (cell, calls) = ScriptedLock::new_cell(script);
  let seen = cell.with(|value| {
    *value += 1;
    *value
  });
  assert_eq!(seen, 2);
  let calls = calls.lock().unwrap().clone();
  assert_eq!(cell.with(|value| *value), 2);
  calls
}

fn panic_text(payload: &(dyn Any + Send)) -> Option<&'static str> {
  payload.downcast_ref::<&'static str>().copied()
}

#[test]
fn a_free_lock_is_taken_and_released_without_a_closed_section() {
  assert_eq!(calls_of(Script::Free), vec!["try_acquire", "release"]);
}

#[test]
fn a_held_lock_is_waited_for_without_asking_again() {
  assert_eq!(calls_of(Script::Held), vec!["try_acquire", "lock"]);
}

#[test]
fn a_free_lock_with_closed_sections_only_is_not_waited_for() {
  assert_eq!(calls_of(Script::SectionsOnlyFree), vec!["try_acquire", "try_lock"]);
}

#[test]
fn a_held_lock_with_closed_sections_only_is_waited_for_after_try_lock() {
  assert_eq!(calls_of(Script::SectionsOnlyHeld), vec!["try_acquire", "try_lock", "lock"]);
}

#[test]
fn a_section_that_unwinds_releases_the_lock() {
  for (script, released) in [
    (Script::Free, vec!["try_acquire", "release"]),
    (Script::Held, vec!["try_acquire", "lock"]),
    (Script::SectionsOnlyFree, vec!["try_acquire", "try_lock"]),
  ] {
    let (cell, calls) = ScriptedLock::new_cell(script);
    let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| {
      cell.with(|value| {
        *value = 7;
        panic!("section");
      })
    }));

    assert_eq!(unwound.err().and_then(|payload| panic_text(&*payload)), Some("section"));
    assert_eq!(*calls.lock().unwrap(), released);
    // The lock under the script is free: a lock left held would refuse here instead of hanging.
    let ran = cell.lock.try_lock(&mut || {});
    assert!(ran, "the unwound section left the lock held");
    assert_eq!(cell.with(|value| *value), 7);
  }
}

#[test]
fn threads_take_turns_on_the_value() {
  const THREADS: usize = 4;
  const ROUNDS: usize = 2_000;
  let (closed, _calls) = ScriptedLock::new_cell(Script::SectionsOnlyFree);
  for cell in [LockCell::new(1), closed] {
    thread::scope(|scope| {
      for _ in 0..THREADS {
        scope.spawn(|| {
          for _ in 0..ROUNDS {
            // A read and a write apart from each other: two sections at once would lose a count.
            cell.with(|value| {
              let seen = *value;
              thread::yield_now();
              *value = seen + 1;
            });
          }
        });
      }
    });
    assert_eq!(cell.with(|value| *value), 1 + (THREADS * ROUNDS) as i32);
  }
}
