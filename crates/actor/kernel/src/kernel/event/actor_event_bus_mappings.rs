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
  /// or `None` when the pair is there already or when `classifier` is among
  /// its own subscribers (`event/EventBus.scala:319-320`).
  ///
  /// This starts no watch. [`Mappings::watch`] does so once the registration is
  /// logged.
  pub(super) fn associate(&self, classifier: &ActorRef, subscriber: &ActorRef) -> Option<(Self, bool)> {
    let held = self.subscribers_of(classifier);
    if held.binary_search_by(|existing| existing.compare_to(classifier)).is_ok() {
      return None;
    }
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

  /// Ends the watch of `subscriber`, or answers `None` when there is none.
  ///
  /// Stands for `context.unwatch`, which follows the log line of a removal
  /// (`event/ActorClassificationUnsubscriber.scala:55-61`). The watch of an
  /// actor that has ended goes before the unsubscriber receives `Terminated`
  /// and logs that (`actor/dungeon/DeathWatch.scala:100-114`).
  pub(super) fn unwatch(&self, subscriber: &ActorRef) -> Option<(Self, ())> {
    if !self.watches(subscriber) {
      return None;
    }
    let mut next = self.clone();
    Arc::make_mut(&mut next.watched).retain(|watched| watched != subscriber);
    Some((next, ()))
  }

  /// Removes the pair, and answers the state of the sequence that its
  /// `Unregister` meets, or `None` when the pair is not there.
  ///
  /// This ends no watch. [`Mappings::unwatch`] does so once the removal is
  /// logged.
  pub(super) fn dissociate_pair(
    &self,
    classifier: &ActorRef,
    subscriber: &ActorRef,
  ) -> Option<(Self, NotificationSequence)> {
    let held = self.subscribers_of(classifier);
    let at = held.binary_search_by(|existing| existing.compare_to(subscriber)).ok()?;
    let mut subscribers = held.to_vec();
    subscribers.remove(at);
    let mut next = self.clone();
    next.put(classifier, subscribers);
    let sequence = next.sequence;
    Some((next, sequence))
  }

  /// Removes `actor` as a classifier with its whole set, or answers `None` when
  /// it is none.
  ///
  /// Mirrors `dissociateAsMonitored` (`event/EventBus.scala:333-341`). The
  /// subscribers of `actor` stay watched, because the original sends no
  /// `Unregister` for them. Dropping a classifier, even an empty one, takes a
  /// sequence number without a message, so the unsubscriber stashes every later
  /// message.
  pub(super) fn dissociate_classifier(&self, actor: &ActorRef) -> Option<(Self, ())> {
    let is_key = self.classifier_keys.contains(&actor.key());
    let at = self.backing.iter().position(|(to, _)| to == actor);
    if !is_key && at.is_none() {
      return None;
    }
    let mut next = self.clone();
    if let Some(at) = at {
      Arc::make_mut(&mut next.backing).remove(at);
    }
    next.sequence = next.sequence.after_dissociation(is_key);
    if !next.sequence.processes_notifications() {
      next.classifier_keys = Arc::new(BTreeSet::new());
    }
    Some((next, ()))
  }

  /// Returns the classifiers of `subscriber`, in the order of
  /// [`ActorRef::compare_to`]. Pekko goes through its map, whose order depends
  /// on its size and history.
  fn classifiers_of(&self, subscriber: &ActorRef) -> Vec<ActorRef> {
    let has_subscriber =
      |subscribers: &[ActorRef]| subscribers.binary_search_by(|existing| existing.compare_to(subscriber)).is_ok();
    let mut classifiers: Vec<_> =
      self.backing.iter().filter(|(_, held)| has_subscriber(held)).map(|(to, _)| to.clone()).collect();
    classifiers.sort_by(ActorRef::compare_to);
    classifiers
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

  /// Removes `actor` as a classifier and as a subscriber of every other one, and
  /// answers for each removed pair what [`Mappings::dissociate_pair`] answers.
  ///
  /// Follows `dissociate(actor)` (`event/EventBus.scala:332-364`): one swap
  /// takes `actor` out as a classifier, when it is one. The state after that
  /// names the classifiers that `actor` has to leave, and each of them takes a
  /// swap of its own. So other threads see the states in between, and a pair
  /// that one of them takes out first takes no swap here.
  pub(super) fn dissociate(&self, seen: &mut Arc<Mappings>, actor: &ActorRef) -> Vec<NotificationSequence> {
    self.change(seen, |state| state.dissociate_classifier(actor));
    let classifiers = seen.classifiers_of(actor);
    classifiers
      .iter()
      .filter_map(|classifier| self.change(seen, |state| state.dissociate_pair(classifier, actor)))
      .collect()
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
