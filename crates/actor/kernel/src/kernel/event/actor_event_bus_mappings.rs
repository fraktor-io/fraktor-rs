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

//! The subscriptions of an actor event bus, as states that replace each other.

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use core::mem;

use fraktor_actor_kernel_domain::event::NotificationSequence;
use fraktor_actor_port::sync::RawLock;
use portable_atomic::{AtomicPtr, Ordering};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::sync::{Arc, LockCell};

#[cfg(test)]
#[path = "actor_event_bus_mappings_test.rs"]
mod tests;

/// One state of the subscriptions. It never changes: an operation answers the
/// state that follows it, which shares the parts that stay the same.
///
/// Mirrors `ManagedActorClassificationMappings` (`event/EventBus.scala:277-297`).
/// It also holds what Pekko keeps in `ActorClassificationUnsubscriber`: whom
/// the unsubscriber watches, and whether it waits for a sequence number that
/// no message carries.
#[derive(Clone)]
pub(super) struct Mappings {
  /// Each classifier with its subscribers, in the order of
  /// [`ActorRef::compare_to`]. Two subscribers that compare equal are one.
  backing: Arc<Vec<(ActorRef, Arc<Vec<ActorRef>>)>>,
  /// The keys of Pekko's `backing`. A classifier stays one after its last
  /// subscriber leaves (`event/EventBus.scala:288-291`), and only its identity
  /// is kept, so that an empty classifier does not retain an actor.
  classifier_keys: Arc<BTreeSet<(u64, u32)>>,
  sequence: NotificationSequence,
  watched: Arc<Vec<ActorRef>>,
}

/// The `Unregister` messages of one operation: the state of the sequence they
/// meet, and how many the operation sends.
pub(super) type Unregisters = (NotificationSequence, usize);

impl Mappings {
  fn empty() -> Self {
    Self {
      backing: Arc::new(Vec::new()),
      classifier_keys: Arc::new(BTreeSet::new()),
      sequence: NotificationSequence::InOrder,
      watched: Arc::new(Vec::new()),
    }
  }

  /// Returns the subscribers of `classifier`, in the order of
  /// [`ActorRef::compare_to`].
  pub(super) fn subscribers_of(&self, classifier: &ActorRef) -> &[ActorRef] {
    self.backing.iter().find(|(to, _)| to == classifier).map_or(&[], |(_, subscribers)| subscribers.as_slice())
  }

  /// Returns whether the end of `actor` removes its subscriptions.
  pub(super) fn watches(&self, actor: &ActorRef) -> bool {
    self.watched.contains(actor)
  }

  /// Adds the pair, and answers whether the unsubscriber processes `Register`,
  /// or `None` when the pair is there already.
  ///
  /// This starts no watch. [`Mappings::watch`] does so once the registration is
  /// logged. A classifier that is among its own subscribers still takes others,
  /// which Pekko refuses (`event/EventBus.scala:319-320`, #2523).
  pub(super) fn associate(&self, classifier: &ActorRef, subscriber: &ActorRef) -> Option<(Self, bool)> {
    let held = self.subscribers_of(classifier);
    let at = held.binary_search_by(|existing| existing.compare_to(subscriber)).err()?;
    let mut subscribers = held.to_vec();
    subscribers.insert(at, subscriber.clone());
    let mut next = self.clone();
    next.put(classifier, subscribers);
    let registers = next.sequence.processes_notifications();
    if registers && !next.classifier_keys.contains(&classifier.key()) {
      Arc::make_mut(&mut next.classifier_keys).insert(classifier.key());
    }
    Some((next, registers))
  }

  /// Watches a subscriber that [`Mappings::associate`] registered, as
  /// `context.watch` does once the registration is logged
  /// (`event/ActorClassificationUnsubscriber.scala:44-50`), or answers `None`
  /// when it is watched already.
  pub(super) fn watch(&self, subscriber: &ActorRef) -> Option<(Self, ())> {
    if self.watches(subscriber) {
      return None;
    }
    let mut next = self.clone();
    Arc::make_mut(&mut next.watched).push(subscriber.clone());
    Some((next, ()))
  }

  /// Removes the pair, or answers `None` when it is not there.
  pub(super) fn dissociate_pair(&self, classifier: &ActorRef, subscriber: &ActorRef) -> Option<(Self, Unregisters)> {
    let held = self.subscribers_of(classifier);
    let at = held.binary_search_by(|existing| existing.compare_to(subscriber)).ok()?;
    let mut subscribers = held.to_vec();
    subscribers.remove(at);
    let mut next = self.clone();
    next.put(classifier, subscribers);
    let unregisters = next.unregister(subscriber, 1);
    Some((next, unregisters))
  }

  /// Removes `actor` as a classifier and as a subscriber of every other one.
  ///
  /// Mirrors `dissociate(actor)` (`event/EventBus.scala:332-364`):
  /// `dissociateAsMonitored` comes first and drops the whole set of `actor`,
  /// then `dissociateAsMonitor` drops `actor` from the sets that are left.
  /// The subscribers of `actor` stay watched, because the original sends no
  /// `Unregister` for them. Dropping a classifier, even an empty one, takes a
  /// sequence number without a message, so the unsubscriber stashes the
  /// `Unregister` messages that follow, and every later message.
  pub(super) fn dissociate(&self, actor: &ActorRef) -> (Self, Unregisters) {
    let mut next = self.clone();
    let backing = Arc::make_mut(&mut next.backing);
    backing.retain(|(to, _)| to != actor);
    let mut pairs = 0;
    for (_, subscribers) in backing.iter_mut() {
      if let Ok(at) = subscribers.binary_search_by(|existing| existing.compare_to(actor)) {
        Arc::make_mut(subscribers).remove(at);
        pairs += 1;
      }
    }
    backing.retain(|(_, subscribers)| !subscribers.is_empty());
    next.sequence = next.sequence.after_dissociation(next.classifier_keys.contains(&actor.key()));
    if !next.sequence.processes_notifications() {
      next.classifier_keys = Arc::new(BTreeSet::new());
    }
    let unregisters = next.unregister(actor, pairs);
    (next, unregisters)
  }

  /// Removes `actor`, which has ended, as [`Mappings::dissociate`] does, or
  /// answers `None` when the unsubscriber does not watch it.
  ///
  /// The end is told once, so the watch goes even when the sequence stashes
  /// the `Unregister` messages (`event/ActorClassificationUnsubscriber.scala:66-72`).
  pub(super) fn terminate(&self, actor: &ActorRef) -> Option<(Self, Unregisters)> {
    if !self.watches(actor) {
      return None;
    }
    let (mut next, unregisters) = self.dissociate(actor);
    next.unwatch(actor);
    Some((next, unregisters))
  }

  fn put(&mut self, classifier: &ActorRef, subscribers: Vec<ActorRef>) {
    let backing = Arc::make_mut(&mut self.backing);
    match backing.iter().position(|(to, _)| to == classifier) {
      | Some(index) if subscribers.is_empty() => {
        backing.remove(index);
      },
      | Some(index) => backing[index].1 = Arc::new(subscribers),
      | None => backing.push((classifier.clone(), Arc::new(subscribers))),
    }
  }

  fn unregister(&mut self, subscriber: &ActorRef, pairs: usize) -> Unregisters {
    if pairs > 0 && self.sequence.processes_notifications() {
      self.unwatch(subscriber);
    }
    (self.sequence, pairs)
  }

  fn unwatch(&mut self, subscriber: &ActorRef) {
    if self.watches(subscriber) {
      Arc::make_mut(&mut self.watched).retain(|watched| watched != subscriber);
    }
  }
}

/// The current [`Mappings`] of a bus, which any thread may replace.
///
/// Stands in for the `AtomicReference` that holds Pekko's mappings
/// (`event/EventBus.scala:299-300`). The lock guards the pointer only: a
/// section copies it or replaces it. Nothing is computed, compared or dropped
/// under the lock, and no code of a user runs there, so a thread that finds
/// the lock held waits for a few instructions and is never refused.
pub(super) struct SharedMappings {
  current: LockCell<Arc<Mappings>>,
  /// The address of the current mappings. Whoever holds a state keeps its
  /// address from being used again, so equal addresses mean the same state.
  address: AtomicPtr<Mappings>,
}

impl SharedMappings {
  pub(super) fn new(lock: Box<dyn RawLock>) -> Self {
    let empty = Arc::new(Mappings::empty());
    let address = AtomicPtr::new(Arc::as_ptr(&empty).cast_mut());
    Self { current: LockCell::new(lock, "ActorEventBus::mappings", empty), address }
  }

  /// Returns the current mappings, as `mappings.get` does.
  pub(super) fn get(&self) -> Arc<Mappings> {
    self.current.with(|current| Arc::clone(current))
  }

  /// Makes `seen` the current mappings. It takes the lock only when another
  /// state has replaced `seen`.
  pub(super) fn refresh(&self, seen: &mut Arc<Mappings>) {
    if self.address.load(Ordering::Acquire).cast_const() != Arc::as_ptr(seen) {
      *seen = self.get();
    }
  }

  /// Replaces the mappings with the state that `change` answers for them, and
  /// returns the outcome of `change`, or `None` when it changes nothing.
  ///
  /// Follows `associate` and `dissociate` (`event/EventBus.scala:309-330`,
  /// `:366-383`): when another thread replaced the state that `change` saw,
  /// nothing is replaced and `change` runs again on the state that won. Only
  /// the outcome that belongs to the replaced state is returned. `seen` is a
  /// state the caller holds, and becomes the one that the call leaves.
  pub(super) fn change<R>(
    &self,
    seen: &mut Arc<Mappings>,
    change: impl Fn(&Mappings) -> Option<(Mappings, R)>,
  ) -> Option<R> {
    loop {
      self.refresh(seen);
      let (next, outcome) = change(seen)?;
      let next = Arc::new(next);
      if self.compare_and_set(seen, Arc::clone(&next)) {
        *seen = next;
        return Some(outcome);
      }
    }
  }

  /// Puts `next` in the place of `seen`, as `mappings.compareAndSet` does, and
  /// answers whether `seen` was still the current state. The state that goes,
  /// or `next` when it does not come in, is dropped outside the lock.
  fn compare_and_set(&self, seen: &Arc<Mappings>, next: Arc<Mappings>) -> bool {
    let outcome = self.current.with(|current| {
      if !Arc::ptr_eq(current, seen) {
        return Err(next);
      }
      self.address.store(Arc::as_ptr(&next).cast_mut(), Ordering::Release);
      Ok(mem::replace(current, next))
    });
    outcome.is_ok()
  }
}
