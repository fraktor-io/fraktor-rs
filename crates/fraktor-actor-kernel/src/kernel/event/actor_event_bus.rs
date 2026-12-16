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

//! The event bus that maps a classifier actor to the subscribers of its events.

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use alloc::vec::Vec;

use portable_atomic::AtomicBool;
use portable_atomic::Ordering;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::logging::Debug;
use crate::kernel::event::EventStream;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::{LockCell, SpinLockFactory};
use fraktor_actor_kernel_domain::event::NotificationSequence;
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "actor_event_bus_test.rs"]
mod tests;

/// The class the ported debug events report, standing in for the `Class` of the
/// unsubscriber that Pekko names.
use core::mem;
const DEBUG_LOG_CLASS: i32 = 0;

/// An event bus whose classifier is an actor.
///
/// Mirrors `org.apache.pekko.event.ActorEventBus` with
/// `ManagedActorClassification`: an event is delivered to the subscribers of the
/// actor that classifies it, and the bus stops watching a subscriber once the
/// subscriber stops. The classifier actor is not watched, so its end leaves the
/// subscriptions in place, as Pekko's unsubscriber does by watching only the
/// subscribers. When a watched subscriber that is also a classifier stops, the
/// subscriptions to it as a classifier go too, as Pekko's
/// `dissociate(actor)` removes the actor from both sides.
///
/// Processing Register for an actor that already stopped triggers the same
/// cleanup as a later termination. Removing a classifier consumes a sequence
/// number without sending a notification. Pekko stashes subsequent Register
/// and Unregister messages, so the table still changes but those messages
/// neither update watches nor emit debug events.
///
/// The subscription table itself is not shared: the bus owns it without a
/// lock, and `publish` reads it directly (stage 1 of #234, design section
/// 2.4). The termination callback shares watches, classifier identities,
/// notification sequence state and pending removals with the bus. It holds
/// only weak handles to that shared state and to the event stream, so it cannot extend
/// their lifetimes after the bus is dropped. Both handles must upgrade before
/// subscriptions or debug events change. The callback never touches the
/// executor.
///
/// `publish`, `subscribe`, and `unsubscribe` first read the flag with
/// `Acquire`; only when it stands do they take the lock and remove the
/// pending subscribers from the table, before they decide anything else. A
/// plain `publish` therefore costs one atomic load and no lock, and a
/// subscriber that has stopped is out of the table before the next
/// `publish` chooses its recipients, so it receives nothing, as before.
pub struct ActorEventBus<E: Clone + Send + Sync + 'static> {
  system: WeakActorSystem,
  event_stream: EventStream,
  name: String,
  debug: bool,
  classify: Box<dyn Fn(&E) -> ActorRef>,
  subscriptions: Subscriptions,
  shared: Arc<LockCell<SharedSubscriptions>>,
  removal_pending: Arc<AtomicBool>,
}

impl<E: Clone + Send + Sync + 'static> ActorEventBus<E> {
  /// Creates a bus that delivers the events of a classifier actor.
  ///
  /// `name` is the name the bus reports in its debug events and `debug` decides
  /// whether it reports them at all, standing in for the
  /// `pekko.actor.debug.event-stream` switch that the original test turns on
  /// through configuration.
  pub fn new<F>(system: WeakActorSystem, event_stream: EventStream, name: &str, debug: bool, classify: F) -> Self
  where
    F: Fn(&E) -> ActorRef + 'static,
  {
    let shared =
      Arc::new(LockCell::new(SpinLockFactory.new_lock(), "ActorEventBus::shared", SharedSubscriptions::new()));
    let removal_pending = Arc::new(AtomicBool::new(false));
    let callback = {
      let shared = Arc::downgrade(&shared);
      let removal_pending = Arc::clone(&removal_pending);
      let event_stream = event_stream.downgrade();
      let name = name.to_string();
      move |target: &ActorRef| {
        let Some(shared) = shared.upgrade() else {
          return;
        };
        let Some(event_stream) = event_stream.upgrade() else {
          return;
        };
        let Some(sequence) = borrow(&shared, |shared| shared.terminate(target)) else {
          return;
        };
        removal_pending.store(true, Ordering::Release);
        if debug {
          publish_detach_debug(
            |event| event_stream.publish(event),
            &name,
            target,
            sequence.emits_unregister_debug(debug),
          );
        }
      }
    };
    system.on_termination(callback);
    Self {
      system,
      event_stream,
      name: name.to_string(),
      debug,
      classify: Box::new(classify),
      subscriptions: Subscriptions::new(),
      shared,
      removal_pending,
    }
  }

  /// Subscribes `subscriber` to the events of `to`.
  ///
  /// Mirrors `ManagedActorClassification.subscribe`: a new pair answers `true`
  /// and one the table already holds answers `false`. Each new pair registers
  /// the subscriber with the unsubscriber again (`EventBus.scala:309-330`,
  /// `:419-422`). Each processed Register reports `registered watch`, while
  /// the watch itself is one watch however many pairs there are
  /// (`ActorClassificationUnsubscriber.scala:44-50`). Processing Register for
  /// an already stopped subscriber triggers immediate cleanup. A sequence gap
  /// leaves the new pair in the table without starting a watch.
  pub fn subscribe(&mut self, subscriber: ActorRef, to: ActorRef) -> bool {
    self.apply_pending_removals();
    if !self.subscriptions.add(&to, &subscriber) {
      return false;
    }
    if !borrow(&self.shared, |shared| shared.register(&subscriber, &to)) {
      return true;
    }
    if self.system.is_actor_terminated(&subscriber) {
      if let Some(sequence) = borrow(&self.shared, |shared| shared.terminate(&subscriber)) {
        self.removal_pending.store(true, Ordering::Release);
        self.apply_pending_removals();
        if self.debug {
          publish_detach_debug(
            |event| self.event_stream.publish(event),
            &self.name,
            &subscriber,
            sequence.emits_unregister_debug(self.debug),
          );
        }
      }
    } else if self.debug {
      let registered = format!("registered watch for {} in {}", subscriber.path(), self.name);
      self.event_stream.publish(Debug::new(self.name.clone(), DEBUG_LOG_CLASS, &registered));
    }
    true
  }

  /// Removes the subscription of `subscriber` from `from`.
  ///
  /// Mirrors `ManagedActorClassification.unsubscribe`: a pair the table holds
  /// answers `true` and one it does not hold answers `false`. Each removed pair
  /// sends Unregister even if other pairs remain (`EventBus.scala:366-383`,
  /// `:427-430`). Processing the message ends the watch and, with debugging
  /// enabled, reports `unregistered watch`. A sequence gap leaves the watch
  /// unchanged (`ActorClassificationUnsubscriber.scala:55-64`).
  pub fn unsubscribe(&mut self, subscriber: &ActorRef, from: &ActorRef) -> bool {
    self.apply_pending_removals();
    if !self.subscriptions.remove(from, subscriber) {
      return false;
    }
    let (sequence, removed_watch) = borrow(&self.shared, |shared| shared.unregister(subscriber));
    drop(removed_watch);
    self.publish_unregister_debug(subscriber, sequence, 1);
    true
  }

  /// Removes this actor both as a classifier and as a subscriber of every classifier.
  ///
  /// Pekko removes the classifier first (`EventBus.scala:332-364,412-414`).
  /// Even an empty classifier consumes a sequence number without notifying the
  /// unsubscriber. It then stashes this call's unregister notifications and all
  /// later watch changes. Otherwise each removed pair produces one unregister
  /// notification, and unrelated subscriptions keep their watches.
  pub fn unsubscribe_all(&mut self, subscriber: &ActorRef) {
    self.apply_pending_removals();
    let removed = self.subscriptions.dissociate(subscriber);
    let (sequence, removed_watch) = borrow(&self.shared, |shared| {
      shared.advance_after_dissociation(subscriber);
      if removed == 0 {
        return (shared.sequence, None);
      }
      shared.unregister(subscriber)
    });
    drop(removed_watch);
    self.publish_unregister_debug(subscriber, sequence, removed);
  }

  fn publish_unregister_debug(&self, subscriber: &ActorRef, sequence: NotificationSequence, count: usize) {
    if count == 0 || !sequence.emits_unregister_debug(self.debug) {
      return;
    }
    let unregistered = format!("unregistered watch of {} in {}", subscriber.path(), self.name);
    for _ in 0..count {
      self.event_stream.publish(Debug::new(self.name.clone(), DEBUG_LOG_CLASS, &unregistered));
    }
  }

  /// Publishes `event` to every subscriber of its classifier actor.
  ///
  /// Mirrors `ManagedActorClassification.publish`, which walks the
  /// `TreeSet[ActorRef]` of the classifier: the subscribers receive the event
  /// in the order of [`ActorRef::compare_to`], not in the order they
  /// subscribed, and from no sender, as `refs.foreach { _ ! event }` runs
  /// outside any actor.
  pub fn publish(&mut self, event: &E) {
    self.apply_pending_removals();
    let classifier = (self.classify)(event);
    let recipients = self.subscriptions.subscribers_of(&classifier);
    let message = Message::new(event.clone());
    for recipient in recipients {
      recipient.tell(message.clone(), recipient.no_sender());
    }
  }

  /// Returns the name the bus reports in its debug events.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Removes the subscribers the termination callback marked as stopped
  /// from the table the bus owns.
  ///
  /// The flag is read first, so the plain path takes no lock. The flag is
  /// cleared while the lock is held and the list is taken, so a removal the
  /// callback records afterwards sets it again; a removal recorded before
  /// the take but reported after the clear only leaves the flag standing
  /// over an empty list, which the next call clears the same way.
  fn apply_pending_removals(&mut self) {
    if !self.removal_pending.load(Ordering::Acquire) {
      return;
    }
    let removal_pending = &self.removal_pending;
    let pending = borrow(&self.shared, |shared| {
      let pending = mem::take(&mut shared.pending_removals);
      removal_pending.store(false, Ordering::Release);
      pending
    });
    for target in &pending {
      self.subscriptions.dissociate(target);
    }
  }
}

/// Runs `f` on the shared subscriptions, panicking when another call holds
/// them.
///
/// A re-entrant or concurrent call fails with the "already borrowed" panic
/// the double borrow of stage 1 of #234 produced, instead of waiting (design
/// section 2.3 and decision D5 in section 9.3).
#[track_caller]
fn borrow<R>(shared: &LockCell<SharedSubscriptions>, f: impl FnOnce(&mut SharedSubscriptions) -> R) -> R {
  shared.try_with(f).unwrap_or_else(|| panic!("already borrowed: re-entrant or concurrent use"))
}

/// Reports the end of the watch of a subscriber that has terminated.
///
/// Shared by the termination callback and `subscribe` so a subscriber that stops
/// later and one that had already stopped both report through the same rule,
/// as `ActorClassificationUnsubscriber` reports them through `Terminated`.
fn publish_detach_debug(publish_debug: impl Fn(Debug), name: &str, target: &ActorRef, unregistered: bool) {
  let path = target.path();
  let terminated = format!("actor {path} has terminated, unsubscribing it from {name}");
  publish_debug(Debug::new(String::from(name), DEBUG_LOG_CLASS, &terminated));
  if unregistered {
    let message = format!("unregistered watch of {path} in {name}");
    publish_debug(Debug::new(String::from(name), DEBUG_LOG_CLASS, &message));
  }
}

/// The classifier-to-subscriber table the bus owns without a lock.
///
/// Mirrors the `Map[ActorRef, immutable.TreeSet[ActorRef]]` of
/// `ManagedActorClassification`: each classifier holds its subscribers in the
/// order of [`ActorRef::compare_to`] (Pekko's `ActorRef.compareTo`), so
/// `publish` delivers in that order whatever the order of the subscriptions,
/// and two subscribers that compare equal are one subscriber.
struct Subscriptions {
  entries: Vec<(ActorRef, Vec<ActorRef>)>,
}

impl Subscriptions {
  fn new() -> Self {
    Self { entries: Vec::new() }
  }

  /// Records the subscription of `subscriber` to `classifier`.
  ///
  /// Returns whether the pair is new.
  fn add(&mut self, classifier: &ActorRef, subscriber: &ActorRef) -> bool {
    let index = match self.entries.iter().position(|(to, _)| to == classifier) {
      | Some(index) => index,
      | None => {
        self.entries.push((classifier.clone(), Vec::new()));
        self.entries.len() - 1
      },
    };
    let subscribers = &mut self.entries[index].1;
    match subscribers.binary_search_by(|existing| existing.compare_to(subscriber)) {
      | Ok(_) => false,
      | Err(at) => {
        subscribers.insert(at, subscriber.clone());
        true
      },
    }
  }

  /// Removes the subscription of `subscriber` to `classifier`.
  fn remove(&mut self, classifier: &ActorRef, subscriber: &ActorRef) -> bool {
    let Some(index) = self.entries.iter().position(|(to, _)| to == classifier) else {
      return false;
    };
    let subscribers = &mut self.entries[index].1;
    let Ok(at) = subscribers.binary_search_by(|existing| existing.compare_to(subscriber)) else {
      return false;
    };
    subscribers.remove(at);
    if subscribers.is_empty() {
      self.entries.remove(index);
    }
    true
  }

  /// Removes every subscription that names `actor`, as a classifier and as a
  /// subscriber.
  ///
  /// Mirrors `ManagedActorClassification.dissociate(actor)`
  /// (`event/EventBus.scala:332-364`), which the unsubscriber calls when a
  /// watched subscriber terminates: `dissociateAsMonitored` drops the whole
  /// set of `actor` as a classifier, then `dissociateAsMonitor` drops `actor`
  /// from every set. Dropping the classifier's set leaves the watch of its
  /// subscribers as it is, as the original sends no `Unregister` for them.
  /// Returns how many other classifiers lost this subscriber.
  fn dissociate(&mut self, actor: &ActorRef) -> usize {
    let mut removed = 0;
    self.entries.retain(|(to, _)| to != actor);
    for (_, subscribers) in &mut self.entries {
      if let Ok(at) = subscribers.binary_search_by(|existing| existing.compare_to(actor)) {
        subscribers.remove(at);
        removed += 1;
      }
    }
    self.entries.retain(|(_, subscribers)| !subscribers.is_empty());
    removed
  }

  /// Returns the subscribers that `classifier` holds, in the order of
  /// [`ActorRef::compare_to`].
  fn subscribers_of(&self, classifier: &ActorRef) -> Vec<ActorRef> {
    self.entries.iter().find(|(to, _)| to == classifier).map(|(_, subscribers)| subscribers.clone()).unwrap_or_default()
  }
}

/// Classifier keys survive removal of the last pair (EventBus.scala:288-295).
/// Keep identities here so an empty classifier does not retain an actor.
struct SharedSubscriptions {
  classifier_keys: BTreeSet<(u64, u32)>,
  sequence: NotificationSequence,
  watched: Vec<ActorRef>,
  pending_removals: Vec<ActorRef>,
}

impl SharedSubscriptions {
  fn new() -> Self {
    Self {
      classifier_keys: BTreeSet::new(),
      sequence: NotificationSequence::InOrder,
      watched: Vec::new(),
      pending_removals: Vec::new(),
    }
  }

  /// Returns whether the unsubscriber processed Register.
  fn register(&mut self, subscriber: &ActorRef, classifier: &ActorRef) -> bool {
    if !self.sequence.processes_notifications() {
      return false;
    }
    self.classifier_keys.insert(classifier.key());
    if !self.watched.contains(subscriber) {
      self.watched.push(subscriber.clone());
    }
    true
  }

  /// Returns the sequence at the point where a watched actor's Unregister arrives.
  fn terminate(&mut self, target: &ActorRef) -> Option<NotificationSequence> {
    let watched = self.unwatch(target)?;
    self.pending_removals.push(watched);
    self.advance_after_dissociation(target);
    Some(self.sequence)
  }

  fn advance_after_dissociation(&mut self, target: &ActorRef) {
    self.sequence = self.sequence.after_dissociation(self.classifier_keys.contains(&target.key()));
    if !self.sequence.processes_notifications() {
      self.classifier_keys.clear();
    }
  }

  fn unregister(&mut self, subscriber: &ActorRef) -> (NotificationSequence, Option<ActorRef>) {
    let watch = if self.sequence.processes_notifications() { self.unwatch(subscriber) } else { None };
    (self.sequence, watch)
  }

  fn unwatch(&mut self, subscriber: &ActorRef) -> Option<ActorRef> {
    let index = self.watched.iter().position(|watched| watched == subscriber)?;
    Some(self.watched.swap_remove(index))
  }
}
