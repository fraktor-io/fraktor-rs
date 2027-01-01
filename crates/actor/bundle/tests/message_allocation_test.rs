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

//! Counts the allocations a message and its clones take.

// A message takes one heap allocation, which holds its payload beside the
// count of its handles (#2299).
//
// Not a port of a Pekko case and not counted in the ledger. The binary has a
// global allocator that counts the allocations of each thread, so the threads
// of the test harness do not show up in the counts.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fmt;

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::consistent_hashing::{ConsistentHashKey, ConsistentHashable};

struct CountingAllocator;

thread_local! {
  static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

// SAFETY: every call is forwarded to the system allocator unchanged. The
// default `alloc_zeroed` and `realloc` call `alloc`, so they are counted too.
unsafe impl GlobalAlloc for CountingAllocator {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOCATIONS.set(ALLOCATIONS.get() + 1);
    // SAFETY: the caller's layout is passed on as given.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the pointer came from `alloc` above with the same layout.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

/// Runs `work` and returns its value with the number of allocations it made.
fn counted<T>(work: impl FnOnce() -> T) -> (T, usize) {
  let before = ALLOCATIONS.get();
  let value = work();
  (value, ALLOCATIONS.get() - before)
}

#[derive(Debug, PartialEq, Eq)]
struct Order {
  id: i64,
  lines: [u64; 4],
}

impl fmt::Display for Order {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "order {}", self.id)
  }
}

impl ConsistentHashable for Order {
  fn consistent_hash_key(&self) -> ConsistentHashKey {
    ConsistentHashKey::from(self.id)
  }
}

fn order() -> Order {
  Order { id: 7, lines: [1, 2, 3, 4] }
}

#[test]
fn a_message_takes_one_allocation() {
  let (plain, new) = counted(|| Message::new(order()));
  let (shown, with_display) = counted(|| Message::with_display(order()));
  let (hashed, from_hashable) = counted(|| Message::from_hashable(order()));

  assert_eq!((new, with_display, from_hashable), (1, 1, 1));
  assert_eq!(plain.downcast_ref::<Order>(), Some(&order()));
  assert_eq!(shown.display_text(), "order 7");
  let Some(ConsistentHashKey::Bytes(key)) = hashed.consistent_hash_key() else {
    panic!("the key of the order is bytes")
  };
  assert_eq!(key, order().id.to_le_bytes());
}

#[test]
fn a_clone_of_a_message_and_its_way_out_take_no_allocation() {
  let message = Message::new(order());

  let (clone, cloned) = counted(|| message.clone());
  assert_eq!(clone.downcast_ref::<Order>(), Some(&order()));
  let shared = message.try_into_inner::<Order>().expect_err("another handle shares the payload");
  drop(clone);
  let (taken, moved_out) = counted(|| shared.try_into_inner::<Order>().ok());

  assert_eq!((cloned, moved_out), (0, 0));
  assert_eq!(taken, Some(order()));
}
