// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2019-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The subscription table that an event stream shares with the loggers it
//! starts.

use alloc::vec::Vec;
use core::any::Any;
use core::any::TypeId;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::Weak;
use crate::kernel::sync::{LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "event_stream_bus_test.rs"]
mod tests;

use crate::kernel::actor::logging::Debug;
/// The subscription table of an event stream.
///
/// Mirrors the `SubchannelClassification` part of
/// `org.apache.pekko.event.EventStream`: a subscriber registers for a channel
/// and receives every event whose class is that channel or a declared subclass
/// of it. A subscription to [`EventClass::any`] therefore reaches every event,
/// because the port treats `any` as the parent of every class.
///
/// The table is shared by cloning the handle. A logger receives it through
/// [`InitializeLogger`](crate::kernel::actor::logging::InitializeLogger), so it
/// must be usable from another thread and cannot hold the actor system. It
/// therefore owns only the channel data, while the stream that creates it adds
/// the debug reporting and the watch on a subscriber's termination.
use alloc::vec;
#[derive(Clone)]
pub struct EventStreamBus {
  state: Arc<LockCell<BusState>>,
}

impl EventStreamBus {
  /// Creates an empty subscription table.
  pub fn new() -> Self {
    Self { state: Arc::new(LockCell::new(SpinLockFactory.new_lock(), "EventStreamBus::state", BusState::new())) }
  }

  /// Records whether the stream that owns this table reports the life
  /// cycle of its subscribers as debug events.
  ///
  /// The flag rides on the table because a registration notice carries
  /// only the table: the executor that delivers the notice reads the
  /// flag here when it publishes the `watching` and `unwatching` events
  /// on the unsubscriber's behalf.
  pub(crate) fn set_debug(&self, debug: bool) {
    self.state.with(|state| state.debug = debug);
  }

  /// Returns whether the owning stream reports subscriber life cycle
  /// events as debug events.
  pub(crate) fn debug_enabled(&self) -> bool {
    self.state.with(|state| state.debug)
  }

  /// Counts a notice the owning stream posted to its unsubscriber.
  pub(crate) fn notice_posted(&self) {
    self.state.with(|state| state.notices_in_flight += 1);
  }

  /// Counts off a notice the executor has handled for the unsubscriber.
  pub(crate) fn notice_taken(&self) {
    self.state.with(|state| state.notices_in_flight = state.notices_in_flight.saturating_sub(1));
  }

  /// Returns the notices posted to the unsubscriber that the executor has
  /// not handled yet.
  pub(crate) fn notices_in_flight(&self) -> usize {
    self.state.with(|state| state.notices_in_flight)
  }

  /// Records that `child` is a subclass of `parent`.
  ///
  /// Rust has no run-time class hierarchy, so a test declares the links that
  /// Pekko reads from `Class.isAssignableFrom`. Declaring the same link twice
  /// changes nothing.
  pub(crate) fn declare_subclass(&self, child: EventClass, parent: EventClass) {
    self.state.with(|state| state.declare_subclass(child, parent));
  }

  /// Subscribes `subscriber` to `event_class`.
  ///
  /// Mirrors `EventStream.subscribe`: the subscriber is added to the channel
  /// and to every known subclass channel, and the call answers whether the
  /// table changed. A repeated subscription answers `false`.
  ///
  /// # Panics
  ///
  /// Panics with `subscriber is null` when `subscriber` is `None`, as Pekko
  /// throws `IllegalArgumentException` for a null subscriber.
  pub fn subscribe(&self, subscriber: Option<ActorRef>, event_class: EventClass) -> bool {
    let subscriber = Self::require_subscriber(subscriber);
    self.state.with(|state| state.subscribe(&subscriber, event_class))
  }

  /// Returns `subscriber`, or panics as Pekko's `EventStream` throws
  /// `IllegalArgumentException("subscriber is null")` for a null one
  /// (`event/EventStream.scala:61`, 72, 85).
  pub(crate) fn require_subscriber(subscriber: Option<ActorRef>) -> ActorRef {
    subscriber.unwrap_or_else(|| panic!("subscriber is null"))
  }

  /// Removes the subscription of `subscriber` from `event_class`.
  ///
  /// Mirrors `EventStream.unsubscribe`: the subscriber leaves the channel and
  /// every known subclass channel, and the call answers whether the table
  /// changed. Removing a channel the subscriber never held answers `false`.
  pub(crate) fn unsubscribe(&self, subscriber: &ActorRef, event_class: EventClass) -> bool {
    self.state.with(|state| state.unsubscribe(subscriber, event_class))
  }

  /// Removes every subscription of `subscriber`.
  ///
  /// Mirrors `EventStream.unsubscribe(subscriber)`.
  pub(crate) fn unsubscribe_all(&self, subscriber: &ActorRef) {
    self.state.with(|state| state.unsubscribe_all(subscriber));
  }

  /// Publishes `event` to every subscriber of its class.
  ///
  /// Mirrors `EventStream.publish`: the recipients are collected before
  /// anything is sent, so a delivery may touch the stream again without
  /// holding the table.
  ///
  /// A value that is already a [`Message`] is published to the subscribers of
  /// the class its payload carries, which is the `event.getClass` of Pekko's
  /// `EventStream.classify`; republishing a received message therefore reaches
  /// the subscribers of the carried event rather than the subscribers of
  /// `Message`. Every other value is published to the subscribers of its own
  /// class.
  ///
  /// Each subscriber receives the event from no sender, as Pekko's
  /// `EventStream.publish` sends `subscriber ! event` from outside any actor
  /// (`EventStream.scala:51-54`).
  pub fn publish<E: Any + Send + Sync>(&self, event: E) {
    Self::publish_through(&self.state, event);
  }

  /// Publishes `event` through an already-promoted handle to the shared state.
  ///
  /// A subscriber that the table itself retains must not hold the table by a
  /// strong reference, or the two would keep each other alive after the stream
  /// is gone. The unhandled-message forwarder is such a subscriber: it keeps
  /// only the weak handle from [`EventStreamBus::downgrade`], upgrades it while
  /// delivering, and publishes through the promoted state. The class
  /// resolution and recipient collection are the same as [`EventStreamBus::publish`].
  fn publish_through<E: Any + Send + Sync>(state: &LockCell<BusState>, event: E) {
    let message = Message::new(event);
    let class = if TypeId::of::<E>() == TypeId::of::<Message>() {
      EventClass::of_type_id(message.payload_type_id())
    } else {
      EventClass::of::<E>()
    };
    let recipients = state.with(|state| state.recipients_of(class));
    for recipient in recipients {
      recipient.tell(message.clone(), recipient.no_sender());
    }
  }

  /// Returns the subscribers a debug event published on this bus
  /// would reach, in the order publishing would reach them.
  pub(crate) fn debug_recipients(&self) -> vec::Vec<ActorRef> {
    let class = EventClass::of::<Debug>();
    self.state.with(|state| state.recipients_of(class))
  }

  /// Returns a weak handle to the shared state of this table.
  ///
  /// A subscriber that the table itself retains must not hold the table by a
  /// strong reference, or the two would keep each other alive after the stream
  /// is gone. The unhandled-message forwarder is such a subscriber: it publishes
  /// through this weak handle and does nothing once the handle no longer
  /// upgrades.
  pub(crate) fn downgrade(&self) -> EventStreamBusWeak {
    EventStreamBusWeak { state: Arc::downgrade(&self.state) }
  }

  /// Returns whether `subscriber` still holds a subscription on any channel.
  ///
  /// Mirrors the check that `EventStreamUnsubscriber` makes before it stops
  /// watching an actor.
  pub(crate) fn has_subscriptions(&self, subscriber: &ActorRef) -> bool {
    self.state.with(|state| state.has_subscriptions(subscriber))
  }

  /// Returns every subscriber that holds at least one subscription.
  ///
  /// Mirrors the `initiallySubscribed` set that Pekko registers with an
  /// unsubscriber when it starts.
  pub(crate) fn subscribers(&self) -> Vec<ActorRef> {
    self.state.with(|state| state.subscribers())
  }
}

impl Default for EventStreamBus {
  fn default() -> Self {
    Self::new()
  }
}

/// A non-owning handle to the shared state of an [`EventStreamBus`].
///
/// A subscriber that the table retains must not hold the table by a strong
/// reference, or the subscription table and that subscriber would keep each
/// other alive after the stream is gone. Such a subscriber stores this handle
/// and publishes through it; once the table is dropped, [`EventStreamBusWeak::publish`]
/// has nothing to upgrade and silently does nothing.
#[derive(Clone)]
pub(crate) struct EventStreamBusWeak {
  state: Weak<LockCell<BusState>>,
}

impl EventStreamBusWeak {
  /// Pins the shared table while a callback checks its other required handles.
  ///
  /// Callers can defer all side effects until every handle has upgraded.
  pub(crate) fn upgrade(&self) -> Option<EventStreamBus> {
    self.state.upgrade().map(|state| EventStreamBus { state })
  }

  /// Publishes `event` to the subscribers of its class while the table is alive.
  ///
  /// Does nothing once the table has been dropped, so a late delivery neither
  /// panics nor reaches the subscribers of a stream that is gone.
  pub(crate) fn publish<E: Any + Send + Sync>(&self, event: E) {
    let Some(bus) = self.upgrade() else {
      return;
    };
    bus.publish(event);
  }
}

type InheritedBranches = Vec<(EventClass, Vec<ActorRef>)>;
type ChannelEntry = (EventClass, Vec<ActorRef>, InheritedBranches);

/// The channels of a bus and the subclass links declared on it.
///
/// Each channel stores its direct subscribers and the subscribers inherited
/// through each direct parent branch, mirroring Pekko's `SubclassifiedIndex`
/// so removing a subscriber from one supertype branch neither drops nor
/// resurrects another branch.
struct BusState {
  channels: Vec<ChannelEntry>,
  subclass_links: Vec<(EventClass, EventClass)>,
  debug: bool,
  notices_in_flight: usize,
}

impl BusState {
  fn new() -> Self {
    Self { channels: Vec::new(), subclass_links: Vec::new(), debug: false, notices_in_flight: 0 }
  }

  fn declare_subclass(&mut self, child: EventClass, parent: EventClass) {
    if child == parent || self.subclass_links.iter().any(|(c, p)| *c == child && *p == parent) {
      return;
    }
    self.subclass_links.push((child, parent));
    self.propagate_subclass_link(child, parent);
  }

  /// Reflects a newly declared link in `child` and the channels below it.
  ///
  /// Mirrors `SubclassifiedIndex.innerAddKey`: the new key is integrated under
  /// its most specific known super-class, and `addValue` recurses into the
  /// sub-keys. Only the subscribers that newly appear in `child` flow down:
  /// the subscribers of the new parent's channel, plus the seed of a channel
  /// created by this declaration. The older parents are not re-read, so a
  /// subscriber explicitly removed from `child` is not brought back by an
  /// unrelated link. Descendants are updated in parent-first order so a deep
  /// descendant receives the new subscribers even when its channel was created
  /// before its parent's.
  fn propagate_subclass_link(&mut self, child: EventClass, new_parent: EventClass) {
    self.ensure(new_parent);
    let before = self.channel(child);
    let child_index = self.ensure(child);
    let any = EventClass::any();
    if new_parent != any {
      self.channels[child_index].2.retain(|(parent, _)| *parent != any);
    }
    let contributed = self.channel(new_parent);
    for subscriber in contributed {
      self.insert_inherited(child, new_parent, &subscriber);
    }
    let after = self.channel(child);
    let added: Vec<ActorRef> = after.iter().filter(|subscriber| !before.contains(subscriber)).cloned().collect();
    let removed: Vec<ActorRef> = before.into_iter().filter(|subscriber| !after.contains(subscriber)).collect();
    if added.is_empty() && removed.is_empty() {
      return;
    }
    let mut descendants = self.descendants_of(child);
    descendants.sort_by_key(|known| self.ancestors(*known).len());
    for descendant in descendants {
      let parents: Vec<EventClass> = self
        .direct_parents(descendant)
        .into_iter()
        .filter(|parent| *parent == child || self.is_descendant_of(*parent, child))
        .collect();
      for parent in parents {
        let parent_subs = self.channel(parent);
        for subscriber in &added {
          if parent_subs.contains(subscriber) {
            self.insert_inherited(descendant, parent, subscriber);
          }
        }
        for subscriber in &removed {
          if !parent_subs.contains(subscriber) {
            self.remove_inherited(descendant, parent, subscriber);
          }
        }
      }
    }
  }

  /// Returns the parents that `class` directly declares, or `any` when `class`
  /// has no declared parent.
  ///
  /// This is the "most specific known super-class" set that Pekko's
  /// `SubclassifiedIndex.innerAddKey` inherits from. `any` stands for the root
  /// super-class (`classOf[Any]`), so a class with no declared parent still
  /// inherits the subscribers of [`EventClass::any`].
  fn direct_parents(&self, class: EventClass) -> Vec<EventClass> {
    let mut parents = Vec::new();
    for (child, parent) in &self.subclass_links {
      if *child == class && !parents.contains(parent) {
        parents.push(*parent);
      }
    }
    let any = EventClass::any();
    if class != any && parents.is_empty() {
      parents.push(any);
    }
    parents
  }

  /// Returns the declared parents of `class`, transitively, plus `any`.
  fn ancestors(&self, class: EventClass) -> Vec<EventClass> {
    let mut found = Vec::new();
    let mut pending = self.direct_parents(class);
    while let Some(next) = pending.pop() {
      if next == class || found.contains(&next) {
        continue;
      }
      found.push(next);
      pending.extend(self.direct_parents(next));
    }
    found
  }

  fn is_descendant_of(&self, class: EventClass, ancestor: EventClass) -> bool {
    class == ancestor || self.ancestors(class).contains(&ancestor)
  }

  fn channel_index(&self, class: EventClass) -> Option<usize> {
    self.channels.iter().position(|(known, _, _)| *known == class)
  }

  fn channel(&self, class: EventClass) -> Vec<ActorRef> {
    let Some(index) = self.channel_index(class) else {
      return Vec::new();
    };
    let (_, own, inherited) = &self.channels[index];
    let mut result = own.clone();
    for (_, subscribers) in inherited {
      for subscriber in subscribers {
        push_unique(&mut result, subscriber.clone());
      }
    }
    result
  }

  /// Creates the channel of `class` when it is unknown, seeded with the
  /// subscribers of the most specific known super-class channels, and
  /// returns the index of the channel.
  ///
  /// Mirrors `SubclassifiedIndex.innerAddKey`: a new key inherits from the
  /// super-classes it is integrated under, not from every transitive ancestor.
  fn ensure(&mut self, class: EventClass) -> usize {
    if let Some(index) = self.channel_index(class) {
      return index;
    }
    let index = self.channels.len();
    self.channels.push((class, Vec::new(), Vec::new()));
    for parent in self.direct_parents(class) {
      self.ensure(parent);
      let inherited = self.channel(parent);
      if !inherited.is_empty() {
        self.channels[index].2.push((parent, inherited));
      }
    }
    index
  }

  fn descendants_of(&self, class: EventClass) -> Vec<EventClass> {
    self
      .channels
      .iter()
      .map(|(known, _, _)| *known)
      .filter(|known| *known != class && self.is_descendant_of(*known, class))
      .collect()
  }

  fn insert_own(&mut self, class: EventClass, subscriber: &ActorRef) -> bool {
    let index = self.ensure(class);
    let own = &mut self.channels[index].1;
    if own.iter().any(|existing| existing == subscriber) {
      return false;
    }
    own.push(subscriber.clone());
    true
  }

  fn insert_inherited(&mut self, class: EventClass, parent: EventClass, subscriber: &ActorRef) -> bool {
    let index = self.ensure(class);
    let inherited = &mut self.channels[index].2;
    if let Some((_, subscribers)) = inherited.iter_mut().find(|(p, _)| *p == parent) {
      if subscribers.iter().any(|existing| existing == subscriber) {
        return false;
      }
      subscribers.push(subscriber.clone());
      return true;
    }
    inherited.push((parent, vec![subscriber.clone()]));
    true
  }

  fn remove_own(&mut self, class: EventClass, subscriber: &ActorRef) -> bool {
    let Some(index) = self.channel_index(class) else {
      return false;
    };
    let own = &mut self.channels[index].1;
    let before = own.len();
    own.retain(|existing| existing != subscriber);
    own.len() != before
  }

  fn remove_inherited(&mut self, class: EventClass, parent: EventClass, subscriber: &ActorRef) -> bool {
    let Some(index) = self.channel_index(class) else {
      return false;
    };
    let inherited = &mut self.channels[index].2;
    let Some((_, subscribers)) = inherited.iter_mut().find(|(p, _)| *p == parent) else {
      return false;
    };
    let before = subscribers.len();
    subscribers.retain(|existing| existing != subscriber);
    subscribers.len() != before
  }

  fn remove_all_from_channel(&mut self, class: EventClass, subscriber: &ActorRef) -> bool {
    let Some(index) = self.channel_index(class) else {
      return false;
    };
    let (_, own, inherited) = &mut self.channels[index];
    let before_own = own.len();
    own.retain(|existing| existing != subscriber);
    let mut changed = own.len() != before_own;
    for (_, subscribers) in inherited.iter_mut() {
      let before = subscribers.len();
      subscribers.retain(|existing| existing != subscriber);
      changed |= subscribers.len() != before;
    }
    changed
  }

  fn subscribe(&mut self, subscriber: &ActorRef, class: EventClass) -> bool {
    self.ensure(class);
    let mut changed = if self.channel(class).contains(subscriber) { false } else { self.insert_own(class, subscriber) };
    let mut descendants = self.descendants_of(class);
    descendants.sort_by_key(|known| self.ancestors(*known).len());
    for descendant in descendants {
      let parents: Vec<EventClass> = self
        .direct_parents(descendant)
        .into_iter()
        .filter(|parent| *parent == class || self.is_descendant_of(*parent, class))
        .collect();
      for parent in parents {
        changed |= self.insert_inherited(descendant, parent, subscriber);
      }
    }
    changed
  }

  fn unsubscribe(&mut self, subscriber: &ActorRef, class: EventClass) -> bool {
    self.ensure(class);
    let mut changed = self.remove_all_from_channel(class, subscriber);
    let mut descendants = self.descendants_of(class);
    descendants.sort_by_key(|known| self.ancestors(*known).len());
    for descendant in descendants {
      changed |= self.remove_own(descendant, subscriber);
      let parents: Vec<EventClass> = self
        .direct_parents(descendant)
        .into_iter()
        .filter(|parent| *parent == class || self.is_descendant_of(*parent, class))
        .collect();
      for parent in parents {
        if !self.channel(parent).contains(subscriber) {
          changed |= self.remove_inherited(descendant, parent, subscriber);
        }
      }
    }
    changed
  }

  fn unsubscribe_all(&mut self, subscriber: &ActorRef) {
    for (_, own, inherited) in &mut self.channels {
      own.retain(|existing| existing != subscriber);
      for (_, subscribers) in inherited.iter_mut() {
        subscribers.retain(|existing| existing != subscriber);
      }
    }
  }

  fn has_subscriptions(&self, subscriber: &ActorRef) -> bool {
    self.channels.iter().any(|(_, own, inherited)| {
      own.iter().any(|existing| existing == subscriber)
        || inherited.iter().any(|(_, subscribers)| subscribers.iter().any(|existing| existing == subscriber))
    })
  }

  fn subscribers(&self) -> Vec<ActorRef> {
    let mut all = Vec::new();
    for (_, own, inherited) in &self.channels {
      for subscriber in own {
        push_unique(&mut all, subscriber.clone());
      }
      for (_, subscribers) in inherited {
        for subscriber in subscribers {
          push_unique(&mut all, subscriber.clone());
        }
      }
    }
    all
  }

  fn recipients_of(&mut self, class: EventClass) -> Vec<ActorRef> {
    self.ensure(class);
    self.channel(class)
  }
}

fn push_unique(subscribers: &mut Vec<ActorRef>, subscriber: ActorRef) {
  if !subscribers.contains(&subscriber) {
    subscribers.push(subscriber);
  }
}
