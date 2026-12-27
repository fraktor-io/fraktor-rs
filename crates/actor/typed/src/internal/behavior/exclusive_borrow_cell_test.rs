// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

extern crate std;

use core::cell::Cell;
use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Arc,
  thread,
};

use super::ExclusiveBorrowCell;
use crate::behavior::ReentrantBehaviorBorrowError;

#[test]
fn rejected_borrows_do_not_release_the_active_guard() {
  let cell = ExclusiveBorrowCell::new(1);
  let mut guard = cell.try_borrow_mut().unwrap();
  *guard += 2;
  for _ in 0..2 {
    assert_eq!(cell.try_borrow_mut().err(), Some(ReentrantBehaviorBorrowError::new()));
  }
  drop(guard);
  assert_eq!(*cell.try_borrow_mut().unwrap(), 3);
}

#[test]
fn unwinding_preserves_the_mutation_and_releases_the_borrow() {
  let cell = ExclusiveBorrowCell::new(0);
  let panic = catch_unwind(AssertUnwindSafe(|| {
    let mut guard = cell.try_borrow_mut().unwrap();
    *guard = 42;
    panic!("handler failed");
  }));
  assert!(panic.is_err());
  assert_eq!(*cell.try_borrow_mut().unwrap(), 42);
}

#[test]
fn non_sync_state_can_change_threads_only_after_release() {
  let cell = Arc::new(ExclusiveBorrowCell::new(Cell::new(0)));
  let guard = cell.try_borrow_mut().unwrap();
  guard.set(7);
  let other = Arc::clone(&cell);
  let rejected = thread::spawn(move || other.try_borrow_mut().err()).join().unwrap();
  assert_eq!(rejected, Some(ReentrantBehaviorBorrowError::new()));
  drop(guard);
  let other = Arc::clone(&cell);
  thread::spawn(move || {
    let state = other.try_borrow_mut().unwrap();
    state.set(state.get() + 1);
  })
  .join()
  .unwrap();
  assert_eq!(cell.try_borrow_mut().unwrap().get(), 8);
}
