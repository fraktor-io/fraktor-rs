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

//! Counts the memory blocks of elements with [`ELEMENT_ALIGN`], which nothing else in this binary uses.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
};

/// The alignment that tells the block of an element from every other one.
pub(crate) const ELEMENT_ALIGN: usize = 32;

thread_local! {
  static ALLOCATED: Cell<usize> = const { Cell::new(0) };
  static FREED: Cell<usize> = const { Cell::new(0) };
}

struct ElementBlocks;

fn count(counter: &Cell<usize>, layout: Layout) {
  if layout.align() == ELEMENT_ALIGN {
    counter.set(counter.get() + 1);
  }
}

// SAFETY: every call is forwarded to the system allocator unchanged. The default `alloc_zeroed` and
// `realloc` call `alloc` and `dealloc`, so they are counted too.
unsafe impl GlobalAlloc for ElementBlocks {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOCATED.with(|allocated| count(allocated, layout));
    // SAFETY: the caller's layout is passed on as given.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, address: *mut u8, layout: Layout) {
    FREED.with(|freed| count(freed, layout));
    // SAFETY: the pointer came from the system allocator with the same layout.
    unsafe { System.dealloc(address, layout) }
  }
}

#[global_allocator]
static ALLOCATOR: ElementBlocks = ElementBlocks;

/// Returns how many blocks of elements this thread has allocated, and how many it has freed.
pub(crate) fn element_blocks() -> (usize, usize) {
  (ALLOCATED.get(), FREED.get())
}
