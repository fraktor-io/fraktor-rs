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

use alloc::collections::VecDeque;
use core::ptr;

use super::BackingQueue;

fn queue_of(values: &[u32]) -> VecDeque<u32> {
  let mut queue = VecDeque::with_capacity(64);
  queue.extend(values);
  queue
}

#[test]
fn a_retain_that_keeps_every_element_leaves_the_storage_alone() {
  let mut queue = queue_of(&[1, 2, 3]);
  let capacity = queue.capacity();
  let head = queue.front().map(ptr::from_ref);

  assert!(!queue.retain_where(&mut |_| true), "nothing was removed");

  assert_eq!(queue, [1, 2, 3]);
  assert_eq!(queue.capacity(), capacity, "the queue keeps its allocation");
  assert_eq!(queue.front().map(ptr::from_ref), head, "no element moved");
}

#[test]
fn a_retain_removes_what_the_predicate_rejects_and_keeps_the_order() {
  let mut queue = queue_of(&[1, 2, 3, 4]);

  assert!(queue.retain_where(&mut |value| value % 2 == 0), "two elements were removed");

  assert_eq!(queue, [2, 4]);
}
