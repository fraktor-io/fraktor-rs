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

//! Unit tests for [`LockCell`](super::LockCell) on both kinds of lock: one
//! that is taken and released in two calls, and one that only runs closed
//! sections.

use crate::kernel::tests::dilated;
use std::boxed::Box;
use std::panic;
use std::string::String;
use std::sync::mpsc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;
use std::vec::Vec;

use super::{LockCell, StaticLockCell};
use crate::kernel::sync::Arc;
use crate::kernel::sync::SpinLockFactory;
use crate::kernel::tests::StdLockFactory;
use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};

mod lock_owner_mbt_test;
mod lock_take_release_mbt_test;

use core::any::Any;
use core::mem;
use core::sync::atomic::{AtomicBool, Ordering};
const PATIENCE: Duration = Duration::from_secs(10);
const WINDOW: Duration = Duration::from_millis(300);

/// A lock of each kind. The kernel's spin lock writes `try_acquire` and
/// `release`; the tests' std lock keeps the port's defaults for them.
fn each_lock() -> [Box<dyn RawLock>; 2] {
  [SpinLockFactory.new_lock(), StdLockFactory.new_lock()]
}

// The tests below say something about both kinds only while `each_lock` makes
// one of each.
#[test]
fn each_lock_makes_one_lock_of_each_kind() {
  let taken = each_lock().map(|lock| {
    let taken = lock.try_acquire();
    if taken.is_ok() {
      // SAFETY: the line above took the lock on this thread.
      unsafe { lock.release() };
    }
    taken
  });

  assert_eq!(taken, [Ok(()), Err(AcquireRefusal::SectionsOnly)]);
}

fn panic_text(payload: &(dyn Any + Send)) -> String {
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|text| String::from(*text)))
    .unwrap_or_default()
}

#[test]
fn with_returns_what_the_closure_returns_and_keeps_the_change() {
  for lock in each_lock() {
    let cell = LockCell::new(lock, "test", 1);

    let before = cell.with(|value| mem::replace(value, 2));

    assert_eq!(before, 1);
    assert_eq!(cell.with(|value| *value), 2);
  }
}

// The lock comes off when the closure unwinds, so the next `with` runs.
#[test]
fn a_panic_inside_with_releases_the_lock() {
  for lock in each_lock() {
    let cell = LockCell::new(lock, "test", 0);

    let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| cell.with(|_| panic!("inside the section"))));

    assert!(unwound.is_err());
    assert_eq!(cell.with(|value| *value), 0);
  }
}

#[test]
fn a_panic_inside_try_with_releases_the_lock() {
  for lock in each_lock() {
    let cell = LockCell::new(lock, "test", 0);

    let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| cell.try_with(|_| panic!("inside the section"))));

    assert!(unwound.is_err());
    assert_eq!(cell.try_with(|value| *value), Some(0));
  }
}

#[test]
fn threads_take_turns_on_the_value() {
  let rounds: u64 = if cfg!(miri) { 100 } else { 10_000 };
  for lock in each_lock() {
    let cell = Arc::new(LockCell::new(lock, "test", 0_u64));
    let workers: Vec<_> = (0..4)
      .map(|_| {
        let cell = Arc::clone(&cell);
        thread::spawn(move || {
          for _ in 0..rounds {
            cell.with(|value| *value += 1);
          }
        })
      })
      .collect();
    for worker in workers {
      worker.join().expect("a worker");
    }

    assert_eq!(cell.with(|value| *value), 4 * rounds);
  }
}

// #1294: the context that holds the cell takes it again further in. The take
// panics with the cell's name and both places instead of waiting for itself.
// The work runs on a thread of its own, so a cell that hangs fails the test
// on the timeout instead of hanging it.
#[test]
fn a_reentry_panics_with_the_name_and_both_places() {
  for lock in each_lock() {
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
      let cell = LockCell::new(lock, "Test::value", 0);
      let outer_line = line!() + 1;
      let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| cell.with(|_| cell.with(|value| *value))));
      let message = unwound.map_err(|payload| panic_text(payload.as_ref()));
      let after = cell.with(|value| *value + 1);
      done_tx.send((message, outer_line, after)).expect("report the outcome");
    });

    let (message, line, after) =
      done_rx.recv_timeout(dilated(PATIENCE)).expect("the re-entry returned instead of hanging");
    let message = message.expect_err("the re-entry panicked");
    assert!(message.contains("lock `Test::value` taken again at"), "{message}");
    assert!(message.contains(&std::format!("lock_cell_test.rs:{line}:")), "{message}");
    assert_eq!(message.matches("lock_cell_test.rs:").count(), 2, "both places are named: {message}");
    assert_eq!(after, 1, "the unwind freed the cell and cleared its record");
  }
}

// The negative control of the test above: the same re-entry on the bare lock,
// with no record in front of it, waits for itself and never returns.
#[test]
fn the_same_reentry_on_the_bare_lock_hangs() {
  let (done_tx, done_rx) = mpsc::channel::<()>();
  thread::spawn(move || {
    let lock = StdLockFactory.new_lock();
    lock.lock(&mut || lock.lock(&mut || {}));
    match done_tx.send(()) {
      | Ok(()) | Err(_) => {},
    }
  });

  assert_eq!(
    done_rx.recv_timeout(dilated(WINDOW)),
    Err(mpsc::RecvTimeoutError::Timeout),
    "the bare lock let its holder in again, or the holder ended without waiting"
  );
}

// A take from another context is not a re-entry: it waits until the section
// ends, then runs.
#[test]
fn another_thread_waits_instead_of_panicking() {
  for lock in each_lock() {
    let cell = Arc::new(LockCell::new(lock, "Test::value", 0));
    let (held_tx, held_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let holder = {
      let cell = Arc::clone(&cell);
      thread::spawn(move || {
        cell.with(|value| {
          held_tx.send(()).expect("report the take");
          release_rx.recv().expect("wait for the release");
          *value = 1;
        });
      })
    };
    held_rx.recv_timeout(dilated(PATIENCE)).expect("the holder took the cell");
    let (read_tx, read_rx) = mpsc::channel();
    let reader = {
      let cell = Arc::clone(&cell);
      thread::spawn(move || read_tx.send(cell.with(|value| *value)).expect("report the read"))
    };

    let early = read_rx.recv_timeout(dilated(WINDOW)).is_ok();
    release_tx.send(()).expect("release the holder");
    assert!(!early, "another thread entered while the holder was inside");
    assert_eq!(read_rx.recv_timeout(dilated(PATIENCE)), Ok(1), "the other thread runs after the holder");
    holder.join().expect("the holder");
    reader.join().expect("the reader did not panic");
  }
}

// A section that unwinds clears the record, so the same context takes the
// cell again without a false re-entry.
#[test]
fn a_section_that_unwinds_clears_the_record() {
  for lock in each_lock() {
    let cell = LockCell::new(lock, "Test::value", 0);

    let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| cell.with(|_| panic!("inside the section"))));
    let again = panic::catch_unwind(panic::AssertUnwindSafe(|| cell.with(|value| *value)));

    assert!(unwound.is_err());
    assert_eq!(again.ok(), Some(0));
  }
}

#[test]
fn try_with_runs_on_a_free_cell_and_refuses_a_held_one() {
  for lock in each_lock() {
    let cell = LockCell::new(lock, "Test::value", 1);

    let free = cell.try_with(|value| mem::replace(value, 2));
    let nested = cell.with(|_| cell.try_with(|value| *value));

    assert_eq!(free, Some(1));
    assert_eq!(nested, None, "the caller's own section holds the cell");
    assert_eq!(cell.with(|value| *value), 2);
  }
}

/// What the cells did with their locks, in order.
type Log = Arc<Mutex<Vec<(&'static str, &'static str)>>>;

/// A spin lock that logs, under its name, each call that takes it or lets it
/// go.
struct LoggedLock {
  name: &'static str,
  log: Log,
  lock: Box<dyn RawLock>,
}

impl LoggedLock {
  fn new_cell(name: &'static str, log: &Log) -> LockCell<()> {
    let lock = Self { name, log: Arc::clone(log), lock: SpinLockFactory.new_lock() };
    LockCell::new(Box::new(lock), name, ())
  }

  fn log(&self, call: &'static str) {
    self.log.lock().expect("the log").push((self.name, call));
  }
}

// SAFETY: every call goes to the spin lock, which keeps the contract.
unsafe impl RawLock for LoggedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.lock.lock(section);
    self.log("lock");
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let ran = self.lock.try_lock(section);
    if ran {
      self.log("try_lock");
    }
    ran
  }

  fn try_acquire(&self) -> Result<(), AcquireRefusal> {
    self.lock.try_acquire()?;
    self.log("try_acquire");
    Ok(())
  }

  unsafe fn release(&self) {
    self.log("release");
    // SAFETY: the caller's promise, passed on.
    unsafe { self.lock.release() };
  }
}

// What `RawLock` promises to a lock that writes the two calls: one `release`
// for each `try_acquire` that took it, in the reverse order, whether the code
// in between returns, unwinds, or is refused by a lock that its caller holds.
#[test]
fn each_take_is_released_once_and_the_last_one_first() {
  let log = Log::default();
  let outer = LoggedLock::new_cell("outer", &log);
  let inner = LoggedLock::new_cell("inner", &log);

  outer.with(|_| inner.with(|_| ()));
  outer.try_with(|_| inner.try_with(|_| assert_eq!(outer.try_with(|_| ()), None)));
  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    outer.with(|_| inner.with(|_| panic!("inside both sections")));
  }));

  assert!(unwound.is_err());
  let one_round = [("outer", "try_acquire"), ("inner", "try_acquire"), ("inner", "release"), ("outer", "release")];
  assert_eq!(*log.lock().expect("the log"), [one_round, one_round, one_round].concat());
}

/// A lock that logs each call, and that its first caller finds held when the
/// test says so.
struct AskedLock {
  held_at_first: AtomicBool,
  calls: Calls,
  lock: Box<dyn RawLock>,
}

type Calls = Arc<Mutex<Vec<&'static str>>>;

impl AskedLock {
  fn log(&self, call: &'static str) {
    self.calls.lock().expect("the calls").push(call);
  }

  fn is_held(&self) -> bool {
    self.held_at_first.swap(false, Ordering::Relaxed)
  }
}

// SAFETY: every call that takes the lock goes to the spin lock, which keeps the
// contract.
unsafe impl RawLock for AskedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.log("lock");
    self.lock.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.log("try_lock");
    !self.is_held() && self.lock.try_lock(section)
  }

  fn try_acquire(&self) -> Result<(), AcquireRefusal> {
    self.log("try_acquire");
    if self.is_held() {
      return Err(AcquireRefusal::Held);
    }
    self.lock.try_acquire()
  }

  unsafe fn release(&self) {
    self.log("release");
    // SAFETY: the caller's promise, passed on.
    unsafe { self.lock.release() };
  }
}

/// An [`AskedLock`] that keeps the port's defaults for the two calls.
struct SectionsOnly(AskedLock);

// SAFETY: as for `AskedLock`.
unsafe impl RawLock for SectionsOnly {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.0.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.0.try_lock(section)
  }
}

/// The calls that a lock gets when `take` takes a cell of it.
fn calls_of(two_calls: bool, held_at_first: bool, take: fn(&LockCell<i32>) -> Option<i32>) -> (Option<i32>, String) {
  let calls = Calls::default();
  let asked = AskedLock {
    held_at_first: AtomicBool::new(held_at_first),
    calls: Arc::clone(&calls),
    lock: SpinLockFactory.new_lock(),
  };
  let lock: Box<dyn RawLock> = if two_calls { Box::new(asked) } else { Box::new(SectionsOnly(asked)) };
  let taken = take(&LockCell::new(lock, "asked", 7));
  let calls = calls.lock().expect("the calls").join(", ");
  (taken, calls)
}

// `lock` is the call that may put its caller to sleep, so it is made only for a
// lock that was found held, and no lock is asked twice whether it is free. A
// lock that keeps the port's defaults gets the calls that it always got.
#[test]
fn a_lock_is_asked_once_and_waited_for_only_when_it_is_held() {
  let with = |cell: &LockCell<i32>| Some(cell.with(|value| *value));
  let try_with = |cell: &LockCell<i32>| cell.try_with(|value| *value);
  let calls = |text: &str| String::from(text);

  assert_eq!(calls_of(false, false, with), (Some(7), calls("try_lock")));
  assert_eq!(calls_of(false, true, with), (Some(7), calls("try_lock, lock")));
  assert_eq!(calls_of(false, false, try_with), (Some(7), calls("try_lock")));
  assert_eq!(calls_of(false, true, try_with), (None, calls("try_lock")));

  assert_eq!(calls_of(true, false, with), (Some(7), calls("try_acquire, release")));
  assert_eq!(calls_of(true, true, with), (Some(7), calls("try_acquire, lock")));
  assert_eq!(calls_of(true, false, try_with), (Some(7), calls("try_acquire, release")));
  assert_eq!(calls_of(true, true, try_with), (None, calls("try_acquire")));
}

/// The interrupt mask of the one core that the next test pretends to run on.
type Mask = Arc<AtomicBool>;

/// A lock that masks interrupts the way `RawLock` describes it: it keeps the
/// state that it found, and `release` puts that state back last.
struct MaskingLock {
  mask: Mask,
  held: AtomicBool,
  found: AtomicBool,
}

impl MaskingLock {
  fn new_cell(name: &'static str, mask: &Mask) -> LockCell<()> {
    let lock = Self { mask: Arc::clone(mask), held: AtomicBool::new(false), found: AtomicBool::new(false) };
    LockCell::new(Box::new(lock), name, ())
  }
}

// SAFETY: `held` lets one holder in at a time, until its `release`. No closed
// section runs.
unsafe impl RawLock for MaskingLock {
  fn lock(&self, _section: &mut dyn FnMut()) {
    panic!("one core has no one to wait for");
  }

  fn try_lock(&self, _section: &mut dyn FnMut()) -> bool {
    panic!("the cell asks this lock with `try_acquire`");
  }

  fn try_acquire(&self) -> Result<(), AcquireRefusal> {
    let found = self.mask.swap(true, Ordering::Relaxed);
    if self.held.swap(true, Ordering::Acquire) {
      self.mask.store(found, Ordering::Relaxed);
      return Err(AcquireRefusal::Held);
    }
    self.found.store(found, Ordering::Relaxed);
    Ok(())
  }

  unsafe fn release(&self) {
    let found = self.found.load(Ordering::Relaxed);
    self.held.store(false, Ordering::Release);
    self.mask.store(found, Ordering::Relaxed);
  }
}

// Interrupts stay masked until the outermost section ends, on every way out of
// it, and code that already ran with them masked keeps them so.
#[test]
fn a_lock_that_masks_interrupts_restores_the_mask_on_every_way_out() {
  let mask = Mask::default();
  let masked = || mask.load(Ordering::Relaxed);
  let outer = MaskingLock::new_cell("outer", &mask);
  let inner = MaskingLock::new_cell("inner", &mask);

  outer.with(|_| {
    inner.with(|_| assert!(masked(), "in both sections"));
    assert!(masked(), "the inner section ended, the outer one runs on");
    assert_eq!(outer.try_with(|_| ()), None);
    assert!(masked(), "a refused take changes nothing");
  });
  assert!(!masked(), "the outermost section ended");

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    outer.with(|_| inner.with(|_| panic!("inside both sections")));
  }));
  assert!(unwound.is_err());
  assert!(!masked(), "the unwind left both sections");

  mask.store(true, Ordering::Relaxed);
  outer.with(|_| ());
  assert!(masked(), "the code around the section had masked them");
}

#[test]
fn static_lock_cell_reentry_panics_with_the_name_and_both_places() {
  static CELL: StaticLockCell<u64> = StaticLockCell::new_static("Test::static_value", 0);

  let (done_tx, done_rx) = mpsc::channel();
  thread::spawn(move || {
    let outer_line = line!() + 1;
    let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| CELL.with(|_| CELL.with(|value| *value))));
    let message = unwound.map_err(|payload| panic_text(payload.as_ref()));
    let after = CELL.with(|value| {
      *value += 1;
      *value
    });
    done_tx.send((message, outer_line, after)).expect("report the outcome");
  });

  let (message, line, after) =
    done_rx.recv_timeout(dilated(PATIENCE)).expect("the re-entry returned instead of hanging");
  let message = message.expect_err("the re-entry panicked");
  assert!(message.contains("lock `Test::static_value` taken again at"), "{message}");
  assert!(message.contains(&std::format!("lock_cell_test.rs:{line}:")), "{message}");
  assert_eq!(message.matches("lock_cell_test.rs:").count(), 2, "both places are named: {message}");
  assert_eq!(after, 1, "the unwind freed the static cell and cleared its record");
}

#[test]
fn static_lock_cell_threads_take_turns() {
  static CELL: StaticLockCell<u64> = StaticLockCell::new_static("Test::static_counter", 0);

  let rounds: u64 = if cfg!(miri) { 100 } else { 10_000 };
  let workers: Vec<_> = (0..4)
    .map(|_| {
      thread::spawn(move || {
        for _ in 0..rounds {
          CELL.with(|value| *value += 1);
        }
      })
    })
    .collect();
  for worker in workers {
    worker.join().expect("a worker");
  }

  assert_eq!(CELL.with(|value| *value), 4 * rounds);
}
