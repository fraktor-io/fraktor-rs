// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// A message's `Clone` and `PartialEq` may use the buffer that holds it, so the
// buffer runs them without holding its lock; a message that is only `Send`
// still makes a buffer a behavior can capture; and reading a message again
// while it is lent out fails with a reason instead of hanging (#1200, #1312).

use std::{
  cell::Cell,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_testkit_typed::behavior_test_kit::stubbed::StubbedActorContext;

// The buffer the messages look into, once it exists.
type Home = Arc<Mutex<Option<StashBuffer<Probe>>>>;

// A message whose `Clone` and `PartialEq` read the size of its buffer.
struct Probe {
  id: u32,
  home: Home,
}

impl Probe {
  fn buffer_size(&self) -> usize {
    let buffer = self.home.lock().expect("home").clone();
    buffer.map_or(0, |buffer| buffer.size())
  }
}

impl Clone for Probe {
  fn clone(&self) -> Self {
    self.buffer_size();
    Self { id: self.id, home: self.home.clone() }
  }
}

impl PartialEq for Probe {
  fn eq(&self, other: &Self) -> bool {
    self.buffer_size();
    self.id == other.id
  }
}

fn stashed(ids: &[u32]) -> (StashBuffer<Probe>, Home) {
  let home: Home = Arc::new(Mutex::new(None));
  let buffer = StashBuffer::new(4);
  *home.lock().expect("home") = Some(buffer.clone());
  for &id in ids {
    buffer.stash(Probe { id, home: home.clone() });
  }
  (buffer, home)
}

#[test]
fn a_message_may_read_its_buffer_while_the_buffer_clones_or_compares_it() {
  let (buffer, home) = stashed(&[1, 2]);

  assert_eq!(buffer.head().map(|probe| probe.id), Some(1));
  assert!(buffer.contains(&Probe { id: 2, home: home.clone() }));
  assert!(!buffer.contains(&Probe { id: 3, home: home.clone() }));
  let mut seen = Vec::new();
  buffer.for_each(|probe| seen.push((probe.id, probe.buffer_size())));
  assert_eq!(seen, [(1, 2), (2, 2)]);
  assert!(buffer.exists(|probe| probe.buffer_size() == 2 && probe.id == 2));

  home.lock().expect("home").take();
}

#[test]
fn an_unstashed_message_may_read_its_buffer() {
  let (buffer, home) = stashed(&[1, 2]);
  let handled = Arc::new(AtomicUsize::new(0));
  let counted = handled.clone();
  let behavior: Behavior<Probe> = Behaviors::receive(move |_: &mut dyn ActorContext<Probe>, probe: Probe| {
    counted.fetch_add(1, Ordering::SeqCst);
    probe.buffer_size();
    Behaviors::same()
  });
  let mut context = StubbedActorContext::new("StashBufferLock");

  buffer.unstash_all(&mut context, behavior);

  assert_eq!(handled.load(Ordering::SeqCst), 2);
  assert!(buffer.is_empty());
  home.lock().expect("home").take();
}

// A read sees the messages that were there when it began and are still there,
// also when messages before them have left the buffer.
#[test]
fn a_read_passes_over_messages_that_leave_and_ends_before_those_that_join() {
  let buffer = StashBuffer::<u32>::new(8);
  let read = |change: &dyn Fn(u32)| {
    let mut seen = Vec::new();
    buffer.for_each(|&message| {
      seen.push(message);
      change(message);
    });
    seen
  };
  let ignore: Behavior<u32> = Behaviors::ignore();
  (0..4).for_each(|message| {
    buffer.stash(message);
  });
  let mut context = StubbedActorContext::new("StashBufferRead");
  buffer.unstash(&mut context, ignore, 1, |message| message);

  assert_eq!(read(&|message| drop(buffer.try_stash(message + 10))), [1, 2, 3], "the new ones are not read");
  assert_eq!(read(&|_| {}), [1, 2, 3, 11, 12, 13]);
  let replaced = |message| {
    if message == 2 {
      buffer.clear();
      buffer.stash(20).stash(21);
    }
  };
  assert_eq!(read(&replaced), [1, 2], "a clear ends the read, whatever joins after it");
  assert_eq!(read(&|_| {}), [20, 21]);
}

fn send_and_sync<T: Send + Sync>(_: &T) {}

#[test]
fn a_buffer_of_messages_that_are_only_send_is_send_and_sync() {
  let buffer = StashBuffer::<Cell<u32>>::new(2);
  buffer.stash(Cell::new(1));
  send_and_sync(&buffer);
  let behavior: Behavior<Cell<u32>> =
    Behaviors::receive(move |_: &mut dyn ActorContext<Cell<u32>>, message: Cell<u32>| {
      buffer.stash(message);
      Behaviors::same()
    });
  drop(behavior);
}

// A message whose `Clone` asks its buffer whether it holds another message,
// and whose `PartialEq` compares ids only.
struct Seeker {
  id: u32,
  home: Arc<Mutex<Option<StashBuffer<Seeker>>>>,
}

impl Clone for Seeker {
  fn clone(&self) -> Self {
    let buffer = self.home.lock().expect("home").clone();
    if let Some(buffer) = buffer {
      buffer.contains(&Seeker { id: 99, home: self.home.clone() });
    }
    Self { id: self.id, home: self.home.clone() }
  }
}

impl PartialEq for Seeker {
  fn eq(&self, other: &Self) -> bool {
    self.id == other.id
  }
}

#[test]
fn reading_a_lent_message_again_fails_with_its_position_and_keeps_the_buffer() {
  let home = Arc::new(Mutex::new(None));
  let buffer = StashBuffer::new(4);
  *home.lock().expect("home") = Some(buffer.clone());
  buffer.stash(Seeker { id: 1, home: home.clone() });
  buffer.stash(Seeker { id: 2, home: home.clone() });

  let failure = panic::catch_unwind(AssertUnwindSafe(|| buffer.head().map(|seeker| seeker.id)))
    .expect_err("the head is read again while lent");
  let reason = failure.downcast_ref::<String>().expect("the panic carries a formatted reason");
  assert!(reason.starts_with("StashBuffer: the message at position 0 is lent out"), "{reason}");

  let mut ids = Vec::new();
  buffer.for_each(|seeker| ids.push(seeker.id));
  assert_eq!(ids, [1, 2]);
  home.lock().expect("home").take();
}

// A message that is neither `Clone` nor `PartialEq`.
struct Opaque(u32);

#[test]
fn for_each_and_exists_need_no_clone() {
  let buffer = StashBuffer::new(4);
  buffer.stash(Opaque(1));
  buffer.stash(Opaque(2));

  let mut ids = Vec::new();
  buffer.for_each(|opaque| ids.push(opaque.0));
  assert_eq!(ids, [1, 2]);
  assert!(buffer.exists(|opaque| opaque.0 == 2));
  assert!(!buffer.exists(|opaque| opaque.0 == 3));
}

#[test]
fn for_each_skips_the_messages_a_clear_removed() {
  let buffer = StashBuffer::new(4);
  buffer.stash(Opaque(1));
  buffer.stash(Opaque(2));
  buffer.stash(Opaque(3));

  let mut ids = Vec::new();
  buffer.for_each(|opaque| {
    ids.push(opaque.0);
    buffer.clear();
  });
  assert_eq!(ids, [1]);
  assert!(buffer.is_empty());
}

#[test]
fn taking_a_lent_head_fails_and_keeps_it_in_the_buffer() {
  let buffer = StashBuffer::<u32>::new(4);
  buffer.stash(1);
  buffer.stash(2);
  let mut context = StubbedActorContext::<u32>::new("StashBufferLock");

  let failure = panic::catch_unwind(AssertUnwindSafe(|| {
    buffer.for_each(|_| {
      let behavior = Behaviors::receive(|_: &mut dyn ActorContext<u32>, _: u32| Behaviors::same());
      buffer.unstash_all(&mut context, behavior);
    });
  }))
  .expect_err("the lent head is taken");
  let reason = failure.downcast_ref::<String>().expect("the panic carries a formatted reason");
  assert!(reason.starts_with("StashBuffer: the message at position 0 is lent out"), "{reason}");

  let mut ids = Vec::new();
  buffer.for_each(|id| ids.push(*id));
  assert_eq!(ids, [1, 2]);
}
