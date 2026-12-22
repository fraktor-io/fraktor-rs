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

// A message takes one heap allocation, which holds its payload beside the
// count of its handles (#2299) and beside a place for the envelope that
// carries it through a mailbox (#95).
//
// Not a port of a Pekko case and not counted in the ledger. The binary has a
// global allocator that counts the allocations of each thread, so the threads
// of the test harness do not show up in the counts.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fmt;
use std::mem;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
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
  assert_eq!(hashed.consistent_hash_key(), Some(order().consistent_hash_key()));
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

struct Keeper(Arc<Mutex<Vec<i64>>>);

impl Actor for Keeper {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let order = message.downcast_ref::<Order>().expect("an order");
    self.0.lock().expect("the orders").push(order.id);
    Ok(())
  }
}

#[test]
fn a_send_allocates_for_its_envelope_only_when_the_message_has_a_copy() {
  let received = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&received);
  let mut system = ActorSystem::new("MessageAllocation", Arc::new(ChannelBoundary::new()));
  let actor = system.try_actor_of(Props::new(move || Keeper(Arc::clone(&sink))), None).expect("an actor");
  let sender = actor.no_sender();
  let numbered = |id| Order { id, ..order() };
  system.run_until_idle();

  // The first send of each run schedules the actor, which the counts leave out.
  actor.tell(numbered(1), sender.clone());
  let ((), new) = counted(|| actor.tell(numbered(2), sender.clone()));
  let message = Message::new(numbered(3));
  let copy = message.clone();
  let ((), copied) = counted(|| actor.tell(copy, sender.clone()));
  system.run_until_idle();
  actor.tell(numbered(4), sender.clone());
  let ((), sent_again) = counted(|| actor.tell(message, sender.clone()));
  system.run_until_idle();

  assert_eq!(new, 1, "the message");
  assert_eq!(copied, 1, "a box for the envelope, beside the message that the test holds");
  assert_eq!(sent_again, 0, "the test sent its only handle");
  assert_eq!(mem::take(&mut *received.lock().expect("the orders")), [1, 2, 3, 4, 3]);
}
