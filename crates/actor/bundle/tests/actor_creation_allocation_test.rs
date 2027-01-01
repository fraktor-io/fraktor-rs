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

//! What the creation of an actor allocates, which the provider of the actor
//! references must not raise (#2500).
//!
//! Not a port of a Pekko case and not counted in the ledger. The binary has a
//! global allocator that counts the allocations of each thread, and the test
//! drives the system by hand, so everything happens on the thread that counts.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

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

/// Runs `work` and returns the number of allocations it made.
fn allocations(work: impl FnOnce()) -> usize {
  let before = ALLOCATIONS.get();
  work();
  ALLOCATIONS.get() - before
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The fewest allocations of `create` over many actors: now and then a table
/// that holds them grows.
fn fewest(mut create: impl FnMut(&str)) -> usize {
  let names: Vec<_> = (100..164).map(|number| format!("actor-{number}")).collect();
  names.iter().map(|name| allocations(|| create(name))).min().expect("some actors")
}

/// Before the provider, the kernel at 7269d45637 took 26 allocations for a
/// top-level actor and 21 for a child. Giving each child its own queue saves
/// three allocations (#2416). A top-level actor saves two because its
/// `UnstartedQueue` owns the boxed queue builder directly (#3553).
///
/// The child here is one that somebody else attaches to the parent. It keeps what it is sent in an
/// `UnstartedQueue` of its own until its start is over, as a top-level actor does and as the
/// `UnstartedCell` of an attached child in Pekko (`dungeon/Children.scala:59-66`,
/// `RepointableActorRef.scala:204-222`), and that takes ten allocations (#4033).
#[test]
fn the_provider_adds_no_allocation_to_the_creation_of_an_actor() {
  let mut system = ActorSystem::new("CreationAllocations", Arc::new(ChannelBoundary::new()));
  let parent = system.actor_of(Props::new(|| Idle));
  system.run_until_idle();
  let weak = system.downgrade();

  let top_level = fewest(|name| {
    system.actor_of_named(Props::new(|| Idle), name).expect("a free name");
  });
  let child = fewest(|name| {
    weak.spawn_child(&parent, Props::new(|| Idle), Some(name), SupervisorStrategy::default_strategy());
  });

  assert_eq!((top_level, child), (24, 28));
}
