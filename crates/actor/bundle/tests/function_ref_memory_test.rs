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

//! Checks that creating and stopping function references does not grow the retained memory.

// Verifies through the public API that repeatedly creating and stopping
// function references (both `ActorSystem::function_ref` + `stop` and
// `ActorContext::add_function_ref` + `remove_function_ref`) keeps retained
// heap memory O(live) / O(1) rather than growing O(total created).
//
// This test binary holds a single test so no concurrent test thread allocates
// while the global allocator measures net live bytes.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct CountingAllocator;

static ALLOCATED: AtomicUsize = AtomicUsize::new(0);
static DEALLOCATED: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call is forwarded to the system allocator unchanged; the
// allocator only updates byte counters.
unsafe impl GlobalAlloc for CountingAllocator {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOCATED.fetch_add(layout.size(), Ordering::SeqCst);
    // SAFETY: the caller's layout is passed on as given.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    DEALLOCATED.fetch_add(layout.size(), Ordering::SeqCst);
    // SAFETY: the pointer came from `alloc` above with the same layout.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

fn live_bytes() -> usize {
  ALLOCATED.load(Ordering::SeqCst).saturating_sub(DEALLOCATED.load(Ordering::SeqCst))
}

struct ChurnActor;

impl Actor for ChurnActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let fref = context.add_function_ref(|_: Option<&ActorRef>, _: Message| {});
    context.remove_function_ref(&fref)?;
    Ok(())
  }
}

#[test]
fn repeated_function_ref_create_and_stop_does_not_grow_retained_memory() {
  const WARMUP: usize = 16;
  const ITERATIONS: usize = 5_000;
  const MAX_RETAINED_BYTES: usize = 4_096;

  let mut system = ActorSystem::new("FunctionRefMemory", Arc::new(ChannelBoundary::new()));
  let churn = system.actor_of(Props::new(|| ChurnActor));
  let sender = system.dead_letters();
  system.run_until_idle();

  for _ in 0..WARMUP {
    let fref = system.function_ref("ephemeral", |_: Option<&ActorRef>, _: Message| {});
    system.stop(&fref);
    drop(fref);
    churn.tell((), sender.clone());
    system.run_until_idle();
  }

  let before = live_bytes();
  for _ in 0..ITERATIONS {
    let fref = system.function_ref("ephemeral", |_: Option<&ActorRef>, _: Message| {});
    system.stop(&fref);
    drop(fref);
    churn.tell((), sender.clone());
    system.run_until_idle();
  }
  let after = live_bytes();
  let retained = after.saturating_sub(before);

  assert!(
    retained <= MAX_RETAINED_BYTES,
    "retained heap grew by {retained} bytes across {} create/stop cycles (before={before}, after={after}, limit={MAX_RETAINED_BYTES})",
    ITERATIONS * 2
  );
}
