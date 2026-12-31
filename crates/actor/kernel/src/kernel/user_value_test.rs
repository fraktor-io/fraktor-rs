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

use alloc::{boxed::Box, vec, vec::Vec};
use core::cell::RefCell;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

use super::UserValue;

/// Notes its number and then panics, as it is dropped.
struct Frail<'a>(u32, &'a RefCell<Vec<u32>>);

impl Drop for Frail<'_> {
  fn drop(&mut self) {
    self.1.borrow_mut().push(self.0);
    resume_unwind(Box::new(self.0));
  }
}

#[test]
fn an_owner_reads_the_value() {
  let double = UserValue::new(|value: u32| value * 2);
  assert_eq!(double(21), 42);
}

#[test]
fn values_side_by_side_go_one_by_one() {
  let dropped = RefCell::default();
  let pair = (UserValue::new(Frail(1, &dropped)), UserValue::new(Frail(2, &dropped)));
  assert!(catch_unwind(AssertUnwindSafe(|| drop(pair))).is_ok(), "no panic leaves");
  assert_eq!(*dropped.borrow(), vec![1, 2]);
}

#[test]
fn values_go_one_by_one_while_another_panic_unwinds() {
  let dropped = RefCell::default();
  let pair = (Frail(1, &dropped), UserValue::new(Frail(2, &dropped)), UserValue::new(Frail(3, &dropped)));
  let raised = catch_unwind(AssertUnwindSafe(|| drop(pair))).expect_err("the first value has no catcher");
  assert_eq!(raised.downcast_ref::<u32>(), Some(&1));
  assert_eq!(*dropped.borrow(), vec![1, 2, 3]);
}

#[test]
fn a_release_hands_over_the_panic() {
  let dropped = RefCell::default();
  let mut lost = Vec::new();
  UserValue::new(Frail(1, &dropped)).release(&mut |payload| lost.push(payload.downcast_ref::<u32>().copied()));
  UserValue::new(7).release(&mut |_| lost.push(None));
  assert_eq!((lost, dropped.into_inner()), (vec![Some(1)], vec![1]));
}

#[test]
fn a_value_that_is_taken_out_belongs_to_the_caller() {
  let dropped = RefCell::default();
  let value = UserValue::new(Frail(1, &dropped));
  assert_eq!(value.0.as_ref().map(|frail| frail.0), Some(1));
  let taken = value.into_inner();
  assert!(dropped.borrow().is_empty());
  assert!(catch_unwind(AssertUnwindSafe(|| drop(taken))).is_err(), "it has no catcher any more");
}
