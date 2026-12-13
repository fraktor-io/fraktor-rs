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

//! Unit tests for [`LockCell`](super::LockCell) on the kernel's spin lock.

use crate::kernel::tests::dilated;
use std::panic;
use std::string::String;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use std::vec::Vec;

use super::{LockCell, StaticLockCell};
use crate::kernel::sync::Arc;
use crate::kernel::sync::SpinLockFactory;
use crate::kernel::tests::StdLockFactory;
use fraktor_actor_port::sync::LockFactory;

mod lock_owner_mbt_test;

use core::any::Any;
use core::mem;
const PATIENCE: Duration = Duration::from_secs(10);
const WINDOW: Duration = Duration::from_millis(300);

fn panic_text(payload: &(dyn Any + Send)) -> String {
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|text| String::from(*text)))
    .unwrap_or_default()
}

#[test]
fn with_returns_what_the_closure_returns_and_keeps_the_change() {
  let cell = LockCell::new(SpinLockFactory.new_lock(), "test", 1);

  let before = cell.with(|value| mem::replace(value, 2));

  assert_eq!(before, 1);
  assert_eq!(cell.with(|value| *value), 2);
}

// The lock comes off when the closure unwinds, so the next `with` runs.
#[test]
fn a_panic_inside_with_releases_the_lock() {
  let cell = LockCell::new(SpinLockFactory.new_lock(), "test", 0);

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| cell.with(|_| panic!("inside the section"))));

  assert!(unwound.is_err());
  assert_eq!(cell.with(|value| *value), 0);
}

#[test]
fn threads_take_turns_on_the_value() {
  let cell = Arc::new(LockCell::new(SpinLockFactory.new_lock(), "test", 0_u64));
  let workers: Vec<_> = (0..4)
    .map(|_| {
      let cell = Arc::clone(&cell);
      thread::spawn(move || {
        for _ in 0..10_000 {
          cell.with(|value| *value += 1);
        }
      })
    })
    .collect();
  for worker in workers {
    worker.join().expect("a worker");
  }

  assert_eq!(cell.with(|value| *value), 40_000);
}

// #1294: the context that holds the cell takes it again further in. The take
// panics with the cell's name and both places instead of waiting for itself.
// The work runs on a thread of its own, so a cell that hangs fails the test
// on the timeout instead of hanging it.
#[test]
fn a_reentry_panics_with_the_name_and_both_places() {
  let (done_tx, done_rx) = mpsc::channel();
  thread::spawn(move || {
    let cell = LockCell::new(SpinLockFactory.new_lock(), "Test::value", 0);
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

// The negative control of the test above: the same re-entry on the bare lock,
// with no record in front of it, waits for itself and never returns.
#[test]
fn the_same_reentry_on_the_bare_lock_hangs() {
  let (done_tx, done_rx) = mpsc::channel::<()>();
  thread::spawn(move || {
    let lock = StdLockFactory.new_lock();
    lock.lock(&mut || lock.lock(&mut || {}));
    done_tx.send(()).ok();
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
  let cell = Arc::new(LockCell::new(StdLockFactory.new_lock(), "Test::value", 0));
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

// A section that unwinds clears the record, so the same context takes the
// cell again without a false re-entry.
#[test]
fn a_section_that_unwinds_clears_the_record() {
  let cell = LockCell::new(SpinLockFactory.new_lock(), "Test::value", 0);

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| cell.with(|_| panic!("inside the section"))));
  let again = panic::catch_unwind(panic::AssertUnwindSafe(|| cell.with(|value| *value)));

  assert!(unwound.is_err());
  assert_eq!(again.ok(), Some(0));
}

#[test]
fn try_with_runs_on_a_free_cell_and_refuses_a_held_one() {
  let cell = LockCell::new(SpinLockFactory.new_lock(), "Test::value", 1);

  let free = cell.try_with(|value| mem::replace(value, 2));
  let nested = cell.with(|_| cell.try_with(|value| *value));

  assert_eq!(free, Some(1));
  assert_eq!(nested, None, "the caller's own section holds the cell");
  assert_eq!(cell.with(|value| *value), 2);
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

  let workers: Vec<_> = (0..4)
    .map(|_| {
      thread::spawn(|| {
        for _ in 0..10_000 {
          CELL.with(|value| *value += 1);
        }
      })
    })
    .collect();
  for worker in workers {
    worker.join().expect("a worker");
  }

  assert_eq!(CELL.with(|value| *value), 40_000);
}
