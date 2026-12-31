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

use alloc::{boxed::Box, rc::Rc, string::String};
use core::cell::Cell;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

use super::UserSlot;

/// Counts its drops, and panics in each of them.
struct Frail(Rc<Cell<u32>>);

impl Drop for Frail {
  fn drop(&mut self) {
    self.0.set(self.0.get() + 1);
    resume_unwind(Box::new(String::from("drop")));
  }
}

#[test]
fn a_drop_that_panics_leaves_an_empty_slot() {
  let drops = Rc::new(Cell::new(0));
  let mut slot = Some(Frail(drops.clone()));
  let raised = catch_unwind(AssertUnwindSafe(|| UserSlot::empty(&mut slot))).expect_err("the slot has no catcher");
  assert_eq!(raised.downcast_ref::<String>().map(String::as_str), Some("drop"));
  assert!(slot.is_none(), "nothing is left that a second drop could reach");
  UserSlot::empty(&mut slot);
  assert_eq!(drops.get(), 1);
}
