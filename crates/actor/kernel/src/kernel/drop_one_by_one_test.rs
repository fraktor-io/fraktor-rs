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

//! Unit tests for [`DropOneByOne`], whose values panic when they are dropped.

use alloc::collections::VecDeque;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::cell::RefCell;

use super::DropOneByOne;
use crate::kernel::execution_host::catch_unwind;

struct Held(u8, Rc<RefCell<Vec<u8>>>);

impl Drop for Held {
  fn drop(&mut self) {
    self.1.borrow_mut().push(self.0);
    panic!("the drop of {} panics (expected)", self.0);
  }
}

fn three_values() -> (DropOneByOne<VecDeque<Held>>, Rc<RefCell<Vec<u8>>>) {
  let dropped = Rc::default();
  let values = [1, 2, 3].map(|number| Held(number, Rc::clone(&dropped)));
  (DropOneByOne(VecDeque::from(values)), dropped)
}

#[test]
fn a_drop_reaches_every_value_and_keeps_the_panics_inside() {
  let (values, dropped) = three_values();
  drop(values);
  assert_eq!(*dropped.borrow(), [1, 2, 3]);
}

#[test]
fn a_drop_that_an_unwind_causes_keeps_the_panics_inside() {
  let (values, dropped) = three_values();
  let outcome = catch_unwind(|| {
    let _values = values;
    panic!("the owner panics (expected)");
  });
  let payload = outcome.expect_err("the panic of the owner goes on");
  assert_eq!(payload.downcast_ref::<&str>(), Some(&"the owner panics (expected)"));
  assert_eq!(*dropped.borrow(), [1, 2, 3]);
}

#[test]
fn clear_leaves_an_empty_collection() {
  let (mut values, dropped) = three_values();
  values.clear();
  assert!(values.is_empty());
  assert_eq!(*dropped.borrow(), [1, 2, 3]);
}

#[test]
fn a_loop_lets_the_first_panic_through_and_drops_the_values_behind_it() {
  let (values, dropped) = three_values();
  let mut seen = 0;
  let outcome = catch_unwind(|| {
    for value in values {
      seen += 1;
      drop(value);
    }
  });
  let payload = outcome.expect_err("the first panic leaves the loop");
  assert!(payload.downcast_ref::<alloc::string::String>().is_some_and(|text| text.contains("drop of 1 ")));
  assert_eq!((seen, dropped.borrow().as_slice()), (1, [1, 2, 3].as_slice()));
}

#[test]
fn a_collection_that_is_taken_out_belongs_to_the_caller() {
  let (values, dropped) = three_values();
  let mut values = values.into_inner();
  assert!(dropped.borrow().is_empty());
  let first = values.pop_front();
  assert!(catch_unwind(|| drop(first)).is_err(), "it has no catcher any more");
  drop(DropOneByOne(values));
  assert_eq!(*dropped.borrow(), [1, 2, 3]);
}
