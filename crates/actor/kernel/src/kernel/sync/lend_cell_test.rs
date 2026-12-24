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

use alloc::boxed::Box;
use core::cell::Cell;
use core::mem;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc;
use std::thread;

use super::LendCell;
use crate::kernel::sync::Arc;
use crate::kernel::tests::dilated;
use core::time::Duration;

const READERS: usize = 4;
const ROUNDS: usize = 500;

/// A value that counts its reads without an atomic, so it is not `Sync`.
struct Read {
  times: Cell<usize>,
  drops: Arc<AtomicUsize>,
}

fn cell_that_counts() -> (LendCell<Read>, Arc<AtomicUsize>) {
  let drops = Arc::new(AtomicUsize::new(0));
  (LendCell::new(Read { times: Cell::new(0), drops: Arc::clone(&drops) }), drops)
}

impl Read {
  fn read(&self) {
    self.times.set(self.times.get() + 1);
  }
}

impl Drop for Read {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::Relaxed);
  }
}

#[test]
fn a_value_is_taken_once() {
  let cell = LendCell::new(Box::new(7));

  assert_eq!(cell.take(), Some(Box::new(7)));
  assert_eq!(cell.take(), None);
  assert!(cell.lend().is_none());
}

#[test]
fn an_empty_cell_has_no_value() {
  let cell = LendCell::<u8>::empty();

  assert!(cell.lend().is_none());
  assert_eq!(cell.take(), None);
}

#[test]
fn a_lent_value_can_be_lent_again_once_it_is_back() {
  let cell = LendCell::new(7);

  for _ in 0..3 {
    assert_eq!(cell.lend().as_deref(), Some(&7));
  }
  assert_eq!(cell.take(), Some(7));
}

#[test]
fn a_reader_that_panics_gives_the_value_back() {
  let cell = LendCell::new(7);

  let read = panic::catch_unwind(AssertUnwindSafe(|| {
    let _lent = cell.lend();
    panic::resume_unwind(Box::new("the reader fails"));
  }));

  assert!(read.is_err());
  assert_eq!(cell.take(), Some(7));
}

#[test]
fn a_taker_waits_for_the_reader() {
  let cell = LendCell::new(7);
  let (taken, answer) = mpsc::channel();
  thread::scope(|scope| {
    let lent = cell.lend().expect("the value is inside");
    scope.spawn(|| taken.send(cell.take()).expect("the test waits for the answer"));

    assert!(answer.recv_timeout(dilated(Duration::from_millis(20))).is_err(), "the reader still has the value");
    drop(lent);

    assert_eq!(answer.recv_timeout(dilated(Duration::from_secs(10))), Ok(Some(7)));
  });
}

#[test]
fn many_readers_have_the_value_one_after_the_other() {
  let (cell, drops) = cell_that_counts();
  thread::scope(|scope| {
    for _ in 0..READERS {
      scope.spawn(|| {
        for _ in 0..ROUNDS {
          cell.lend().expect("nobody takes the value").read();
        }
      });
    }
  });

  let value = cell.take().expect("the value is inside");
  assert_eq!(value.times.get(), READERS * ROUNDS);
  drop(cell);
  assert_eq!(drops.load(Ordering::Relaxed), 0);
  drop(value);
  assert_eq!(drops.load(Ordering::Relaxed), 1);
}

#[test]
fn a_cell_drops_a_value_that_nobody_took_once() {
  let (cell, drops) = cell_that_counts();
  cell.lend().expect("the value is inside").read();
  drop(cell);
  assert_eq!(drops.load(Ordering::Relaxed), 1);

  let (cell, drops) = cell_that_counts();
  mem::forget(cell.lend());
  drop(cell);
  assert_eq!(drops.load(Ordering::Relaxed), 1, "the cell still has a value that a reader forgot to give back");
}
