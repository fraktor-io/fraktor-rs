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

use alloc::boxed::Box;
use core::cell::Cell;
use core::slice;
use std::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_port::sync::{LockFactory, RawLock};

use super::super::ActorEventBus;
use super::SharedMappings;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
  },
  sync::{Arc, SpinLockFactory},
  tests::ChannelBoundary,
};

fn new_system() -> ActorSystem {
  ActorSystem::new("SharedMappings", Arc::new(ChannelBoundary::new()))
}

/// The kernel's spin lock, counting how often it is taken.
struct CountingLock(Box<dyn RawLock>, Arc<AtomicUsize>);

impl CountingLock {
  fn count<R>(&self, section: impl FnOnce() -> R) -> R {
    self.1.fetch_add(1, Ordering::SeqCst);
    section()
  }
}

// SAFETY: every call goes to the spin lock, which keeps the contract.
unsafe impl RawLock for CountingLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.0.lock(&mut || self.count(&mut *section));
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.0.try_lock(&mut || self.count(&mut *section))
  }
}

#[test]
fn a_change_that_loses_the_race_starts_again_from_the_state_that_won() {
  let mut system = new_system();
  let [classifier, first, second] = ["classifier", "first", "second"].map(|name| system.function_ref(name, |_, _| {}));
  let mappings = SharedMappings::new(SpinLockFactory.new_lock());
  let mut seen = mappings.get();
  let tries = Cell::new(0);

  let registers = mappings.change(&mut seen, |state| {
    tries.set(tries.get() + 1);
    if tries.get() == 1 {
      // Another thread is first. No lock is held here, so it does not wait.
      assert!(mappings.change(&mut mappings.get(), |state| state.associate(&classifier, &first)).is_some());
    }
    state.associate(&classifier, &second)
  });

  assert_eq!((registers, tries.get()), (Some(true), 2));
  let current = mappings.get();
  assert_eq!(current.subscribers_of(&classifier).len(), 2, "both changes are in");
  assert!(Arc::ptr_eq(&seen, &current), "the caller is left with the state that it made");
}

#[test]
fn a_change_that_changes_nothing_leaves_the_state_in_its_place() {
  let mut system = new_system();
  let [classifier, subscriber] = ["classifier", "subscriber"].map(|name| system.function_ref(name, |_, _| {}));
  let mappings = SharedMappings::new(SpinLockFactory.new_lock());
  let mut seen = mappings.get();
  assert!(mappings.change(&mut seen, |state| state.associate(&classifier, &subscriber)).is_some());
  assert!(mappings.change(&mut seen, |state| state.watch(&subscriber)).is_some());
  let before = mappings.get();

  assert!(mappings.change(&mut seen, |state| state.associate(&classifier, &subscriber)).is_none());
  assert!(mappings.change(&mut seen, |state| state.watch(&subscriber)).is_none());
  assert!(mappings.change(&mut seen, |state| state.unwatch(&classifier)).is_none());
  assert!(mappings.change(&mut seen, |state| state.dissociate_pair(&subscriber, &subscriber)).is_none());
  assert!(mappings.change(&mut seen, |state| state.dissociate_classifier(&subscriber)).is_none());

  assert!(Arc::ptr_eq(&before, &mappings.get()));
}

fn counted_mappings() -> (SharedMappings, Arc<AtomicUsize>) {
  let taken = Arc::new(AtomicUsize::new(0));
  let lock = CountingLock(SpinLockFactory.new_lock(), Arc::clone(&taken));
  (SharedMappings::new(Box::new(lock)), taken)
}

// EventBus.scala:332-383: one swap when the actor is a classifier, and one for
// each classifier that it leaves as a subscriber.
#[test]
fn an_actor_leaves_in_one_swap_for_each_part_that_there_is_to_remove() {
  let mut system = new_system();
  let [a, b, c] = ["a", "b", "c"].map(|name| system.function_ref(name, |_, _| {}));
  let leaves = |actor: &ActorRef, pairs: &[(&ActorRef, &ActorRef)]| {
    let (mappings, taken) = counted_mappings();
    let mut seen = mappings.get();
    for (classifier, subscriber) in pairs {
      assert!(mappings.change(&mut seen, |state| state.associate(classifier, subscriber)).is_some());
    }
    let before = taken.load(Ordering::SeqCst);
    let removed = mappings.dissociate(&mut seen, actor).len();
    let swaps = taken.load(Ordering::SeqCst) - before;
    assert!(seen.classifiers_of(actor).is_empty() && seen.subscribers_of(actor).is_empty());
    (swaps, removed)
  };

  assert_eq!(leaves(&a, &[(&b, &c)]), (0, 0), "a stranger");
  assert_eq!(leaves(&a, &[(&a, &b), (&a, &c)]), (1, 0), "a classifier of two subscribers");
  assert_eq!(leaves(&a, &[(&b, &a), (&b, &c), (&c, &a)]), (2, 2), "a subscriber of two classifiers");
  assert_eq!(leaves(&a, &[(&a, &b), (&b, &a), (&c, &a)]), (3, 2), "a classifier that has two classifiers");
}

#[test]
fn a_state_that_is_still_current_is_not_read_again() {
  let mut system = new_system();
  let [classifier, subscriber] = ["classifier", "subscriber"].map(|name| system.function_ref(name, |_, _| {}));
  let (mappings, taken) = counted_mappings();
  let mut seen = mappings.get();
  let taken_by = |work: &mut dyn FnMut()| {
    let before = taken.load(Ordering::SeqCst);
    work();
    taken.load(Ordering::SeqCst) - before
  };

  assert_eq!(taken_by(&mut || mappings.refresh(&mut seen)), 0, "nobody replaced the state");
  let mut other = mappings.get();
  let associates =
    &mut || assert!(mappings.change(&mut other, |state| state.associate(&classifier, &subscriber)).is_some());
  assert_eq!(taken_by(associates), 1, "a change on the current state only swaps");
  assert_eq!(taken_by(&mut || mappings.refresh(&mut seen)), 1, "the state was replaced");
  assert_eq!(taken_by(&mut || mappings.refresh(&mut seen)), 0);
  assert_eq!(seen.subscribers_of(&classifier), slice::from_ref(&subscriber));
}

/// Stops an actor when it is dropped, as code of a user may do.
struct StopsOnDrop(WeakActorSystem, ActorRef);

impl Drop for StopsOnDrop {
  fn drop(&mut self) {
    self.0.stop(&self.1);
  }
}

// The table holds the last handle of a subscriber that has ended and that the
// bus does not watch any more. When the table goes, so does the subscriber,
// and what its handler owns may stop another one: the callback then changes
// the subscriptions on the same thread.
#[test]
fn a_replaced_state_goes_outside_the_lock() {
  let mut system = new_system();
  let [first, second, watched] = ["first", "second", "watched"].map(|name| system.function_ref(name, |_, _| {}));
  let last_handle = system.function_ref("lastHandle", {
    let stops = StopsOnDrop(system.downgrade(), watched.clone());
    move |_, _| {
      let _stops = &stops;
    }
  });
  let mut bus = ActorEventBus::new(system.downgrade(), system.event_stream(), "ReplacedState.Bus", false, {
    let first = first.clone();
    move |_: &u32| first.clone()
  });
  assert!(bus.subscribe(watched.clone(), first.clone()));
  assert!(bus.subscribe(last_handle.clone(), first.clone()));
  assert!(bus.subscribe(last_handle.clone(), second.clone()));
  assert!(bus.unsubscribe(&last_handle, &first));
  system.stop(&last_handle);
  drop(last_handle);
  assert!(!system.is_actor_terminated(&watched), "the table still holds the handle");

  bus.unsubscribe_all(&second);

  assert!(system.is_actor_terminated(&watched), "the last handle is gone");
  assert!(!bus.unsubscribe(&watched, &first), "the callback took it out");
}
