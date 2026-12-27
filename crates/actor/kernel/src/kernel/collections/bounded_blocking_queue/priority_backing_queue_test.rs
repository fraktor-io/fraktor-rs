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

use alloc::vec::Vec;
use std::panic::{self, AssertUnwindSafe};

use super::PriorityBackingQueue;
use crate::kernel::collections::bounded_blocking_queue::BackingQueue;

use core::iter;
fn queue_of(values: &[u32]) -> PriorityBackingQueue<u32> {
  let mut queue = PriorityBackingQueue::stable();
  for value in values {
    assert_eq!(queue.offer(*value), Ok(()));
  }
  queue
}

#[test]
fn a_removal_whose_predicate_panics_keeps_the_elements() {
  let mut queue = queue_of(&[3, 1, 2]);
  let removal = panic::catch_unwind(AssertUnwindSafe(|| {
    queue.remove_first(&mut |_| panic!("the equality panics"));
  }));
  assert!(removal.is_err());
  assert_eq!(queue.size(), 3, "a panicking predicate must not drop the elements");
  let drained: Vec<u32> = iter::from_fn(|| queue.poll()).collect();
  assert_eq!(drained, [1, 2, 3], "the heap order holds after the panic");
}

#[test]
fn a_retain_whose_predicate_panics_keeps_the_elements() {
  let mut queue = queue_of(&[5, 4]);
  let retained = panic::catch_unwind(AssertUnwindSafe(|| {
    queue.retain_where(&mut |_| panic!("the equality panics"));
  }));
  assert!(retained.is_err());
  assert_eq!(queue.size(), 2, "a panicking predicate must not drop the elements");
  assert_eq!(queue.poll(), Some(4));
}
