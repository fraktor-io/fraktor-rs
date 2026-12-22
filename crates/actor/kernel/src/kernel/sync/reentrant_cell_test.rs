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

use crate::kernel::tests::dilated;
use std::{
  panic::{self, AssertUnwindSafe},
  sync::{mpsc, Arc},
  thread,
  time::Duration,
  vec,
  vec::Vec,
};

use super::ReentrantCell;
use crate::kernel::sync::{OwnerRecord, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

use core::mem;
const PATIENCE: Duration = Duration::from_secs(5);
const WINDOW: Duration = Duration::from_millis(100);

fn cell(value: Vec<u32>) -> ReentrantCell<Vec<u32>> {
  ReentrantCell::new(SpinLockFactory.new_lock(), "reentrant_cell_test", value)
}

#[test]
fn the_holder_enters_again_and_borrows_between_its_borrows() {
  let cell = cell(vec![1]);
  let outer = cell.enter();
  outer.borrow().push(2);
  {
    let inner = cell.enter();
    inner.borrow().push(3);
  }
  assert_eq!(*outer.borrow(), vec![1, 2, 3]);
  drop(outer);
  let other = OwnerRecord::caller().map_or(1, |me| me.wrapping_add(1));
  assert!(cell.try_take(1, Some(other)), "another context takes the lock after the outermost level");
}

#[test]
fn a_borrow_inside_a_live_borrow_panics() {
  let cell = cell(Vec::new());
  let outer = cell.enter();
  let borrowed = outer.borrow();
  let nested = panic::catch_unwind(AssertUnwindSafe(|| {
    let inner = cell.enter();
    inner.borrow().push(1);
  }));
  assert!(nested.is_err(), "a second borrow while one lives must panic");
  drop(borrowed);
  outer.borrow().push(2);
  assert_eq!(*outer.borrow(), vec![2]);
}

#[test]
fn another_thread_waits_until_the_holder_leaves() {
  let cell = Arc::new(cell(Vec::new()));
  let held = cell.enter();
  let (done_tx, done_rx) = mpsc::channel();
  let other = Arc::clone(&cell);
  let waiter = thread::spawn(move || {
    let entered = other.enter();
    entered.borrow().push(2);
    done_tx.send(()).expect("the test waits");
  });
  assert!(done_rx.recv_timeout(dilated(WINDOW)).is_err(), "the other thread must wait while the lock is held");
  held.borrow().push(1);
  drop(held);
  done_rx.recv_timeout(dilated(PATIENCE)).expect("the other thread enters once the holder leaves");
  waiter.join().expect("the other thread");
  assert_eq!(*cell.enter().borrow(), vec![1, 2]);
}

#[test]
fn suspend_frees_every_level_and_resume_takes_them_back() {
  let cell = Arc::new(cell(Vec::new()));
  let outer = cell.enter();
  let inner = cell.enter();
  let suspended = inner.suspend();
  let other = Arc::clone(&cell);
  let (entered_tx, entered_rx) = mpsc::channel();
  let entering = thread::spawn(move || {
    other.enter().borrow().push(1);
    entered_tx.send(()).expect("the test waits");
  });
  entered_rx.recv_timeout(dilated(PATIENCE)).expect("another thread enters while the lock is suspended");
  entering.join().expect("the other thread");
  let inner = suspended.resume();
  inner.borrow().push(2);
  drop(inner);
  let (done_tx, done_rx) = mpsc::channel();
  let late = Arc::clone(&cell);
  let waiter = thread::spawn(move || {
    late.enter().borrow().push(3);
    done_tx.send(()).expect("the test waits");
  });
  assert!(done_rx.recv_timeout(dilated(WINDOW)).is_err(), "the outer level is held again after resume");
  drop(outer);
  done_rx.recv_timeout(dilated(PATIENCE)).expect("the lock is free after the outer level");
  waiter.join().expect("the late thread");
  assert_eq!(*cell.enter().borrow(), vec![1, 2, 3]);
}

#[test]
fn a_suspended_wait_that_unwinds_gives_the_enclosing_levels_back() {
  let cell = Arc::new(cell(Vec::new()));
  let outer = cell.enter();
  let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
    let inner = cell.enter();
    let _suspended = inner.suspend();
    panic!("the wait unwinds");
  }));
  assert!(unwound.is_err());
  outer.borrow().push(1);
  let other = Arc::clone(&cell);
  let (done_tx, done_rx) = mpsc::channel();
  let waiter = thread::spawn(move || {
    other.enter().borrow().push(2);
    done_tx.send(()).expect("the test waits");
  });
  assert!(done_rx.recv_timeout(dilated(WINDOW)).is_err(), "the outer level is still held");
  drop(outer);
  done_rx.recv_timeout(dilated(PATIENCE)).expect("the lock is free after the outer level");
  waiter.join().expect("the other thread");
}

#[test]
fn a_context_the_host_names_enters_again_and_an_unnamed_one_does_not() {
  let named = cell(Vec::new());
  assert!(named.try_take(1, Some(7)));
  assert!(named.try_take(1, Some(7)), "the named holder enters again");
  assert!(!named.try_take(1, Some(8)), "another named context waits");
  let unnamed = cell(Vec::new());
  assert!(unnamed.try_take(1, None));
  assert!(!unnamed.try_take(1, None), "an unnamed context cannot be told from the holder, so it waits");
}

#[test]
fn a_level_given_back_by_a_context_that_does_not_hold_the_lock_panics() {
  let cell = cell(Vec::new());
  let outer = cell.enter();
  let inner = cell.enter();
  let suspended = inner.suspend();
  let other = OwnerRecord::caller().map_or(1, |me| me.wrapping_add(1));
  assert!(cell.try_take(1, Some(other)), "another context holds the lock while it is suspended");
  let given_back = panic::catch_unwind(AssertUnwindSafe(|| drop(outer)));
  assert!(given_back.is_err(), "the outer level is not this context's while the lock is suspended");
  mem::forget(suspended);
}
