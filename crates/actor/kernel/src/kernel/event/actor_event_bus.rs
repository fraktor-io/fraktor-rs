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
use alloc::format;
use alloc::string::String;
use alloc::string::ToString;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::logging::Debug;
use crate::kernel::event::actor_event_bus_mappings::{Mappings, SharedMappings, Unregisters};
use crate::kernel::event::EventStream;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "actor_event_bus_test.rs"]
mod tests;

/// The class the ported debug events report, standing in for the `Class` of the
/// unsubscriber that Pekko names.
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
/// A subscriber may stop on any thread while the bus is in use. The
/// subscriptions are one immutable state behind one pointer, as Pekko's
/// mappings are behind an `AtomicReference`. The bus and the termination
/// callback each compute the next state from the one they saw and put it in
/// its place. Whoever finds that the other was first starts again from the
/// new state (`event/EventBus.scala:309-330`), so neither waits for the
/// other's work, neither is refused, and no change is lost.
///
/// The bus keeps the state it saw last. `publish` compares its address with
/// that of the current one, which is one atomic load, and takes the lock on
/// the pointer only when a subscriber has stopped since. A subscriber whose
/// stop was told before a `publish` starts is therefore not among its
/// recipients.
///
/// The termination callback holds only weak handles to the subscriptions and
/// to the event stream, so it cannot extend their lifetimes after the bus is
/// dropped. Both handles must upgrade before subscriptions or debug events
/// change. The callback never touches the executor.
pub struct ActorEventBus<E: Clone + Send + Sync + 'static> {
  system: WeakActorSystem,
  event_stream: EventStream,
  name: String,
  debug: bool,
  classify: Box<dyn Fn(&E) -> ActorRef>,
  mappings: Arc<SharedMappings>,
  /// The state this bus saw last, which may have been replaced since.
  seen: Arc<Mappings>,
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
    let mappings = Arc::new(SharedMappings::new(SpinLockFactory.new_lock()));
    system.on_termination(termination_callback(&mappings, &event_stream, name, debug));
    Self {
      system,
      event_stream,
      name: name.to_string(),
      debug,
      classify: Box::new(classify),
      seen: mappings.get(),
      mappings,
    }
  }

  /// Subscribes `subscriber` to the events of `to`.
  ///
  /// Mirrors `ManagedActorClassification.subscribe`: a new pair answers `true`
  /// and one the table already holds answers `false`. Each new pair registers
  /// the subscriber with the unsubscriber again (`EventBus.scala:309-330`,
  /// `:419-422`). Each processed Register reports `registered watch` and then
  /// watches the subscriber, which is one watch however many pairs there are
  /// (`ActorClassificationUnsubscriber.scala:44-50`). So the end of a
  /// subscriber that was not watched before is reported after its
  /// registration. Processing Register for an already stopped subscriber
  /// triggers immediate cleanup. A sequence gap leaves the new pair in the
  /// table without starting a watch.
  pub fn subscribe(&mut self, subscriber: ActorRef, to: ActorRef) -> bool {
    let Some(registers) = self.mappings.change(&mut self.seen, |seen| seen.associate(&to, &subscriber)) else {
      return false;
    };
    if registers {
      self.debug_events().registered(&subscriber);
      // The callback finds the subscriber once it is watched. One that stopped
      // before that is found stopped now.
      let watches = self.mappings.change(&mut self.seen, |seen| seen.watch(&subscriber)).is_some();
      if watches && self.system.is_actor_terminated(&subscriber) {
        if let Some(unregisters) = self.mappings.change(&mut self.seen, |seen| seen.terminate(&subscriber)) {
          self.debug_events().terminated(&subscriber, unregisters);
        }
      }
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
    let Some(unregisters) = self.mappings.change(&mut self.seen, |seen| seen.dissociate_pair(from, subscriber)) else {
      return false;
    };
    self.debug_events().unregistered(subscriber, unregisters);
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
    if let Some(unregisters) = self.mappings.change(&mut self.seen, |seen| Some(seen.dissociate(subscriber))) {
      self.debug_events().unregistered(subscriber, unregisters);
    }
  }

  /// Publishes `event` to every subscriber of its classifier actor.
  ///
  /// Mirrors `ManagedActorClassification.publish`, which reads the mappings
  /// once, before it classifies the event, and walks the `TreeSet[ActorRef]` of
  /// the classifier (`EventBus.scala:395-400`): the subscribers receive the
  /// event in the order of [`ActorRef::compare_to`], not in the order they
  /// subscribed, and from no sender, as `refs.foreach { _ ! event }` runs
  /// outside any actor.
  pub fn publish(&mut self, event: &E) {
    self.mappings.refresh(&mut self.seen);
    let classifier = (self.classify)(event);
    let message = Message::new(event.clone());
    for recipient in self.seen.subscribers_of(&classifier) {
      recipient.tell(message.clone(), recipient.no_sender());
    }
  }

  /// Returns the name the bus reports in its debug events.
  pub fn name(&self) -> &str {
    &self.name
  }

  fn debug_events(&self) -> DebugEvents<'_, impl Fn(Debug) + '_> {
    DebugEvents { publish: |event| self.event_stream.publish(event), name: &self.name, enabled: self.debug }
  }
}

/// Returns the callback that removes the subscriptions of a subscriber when it
/// stops, as `ActorClassificationUnsubscriber` does when it receives
/// `Terminated` (`:66-72`).
///
/// It runs on the thread on which the subscriber stops, whatever the bus does
/// meanwhile. `subscribe` handles a subscriber that had already stopped in the
/// same way. Whichever of the two comes first ends the watch, so the other
/// finds nothing to do and the end is reported once.
fn termination_callback(
  mappings: &Arc<SharedMappings>,
  event_stream: &EventStream,
  name: &str,
  debug: bool,
) -> impl Fn(&ActorRef) + Send + 'static {
  let mappings = Arc::downgrade(mappings);
  let event_stream = event_stream.downgrade();
  let name = name.to_string();
  move |target| {
    let Some(mappings) = mappings.upgrade() else {
      return;
    };
    let Some(event_stream) = event_stream.upgrade() else {
      return;
    };
    if let Some(unregisters) = mappings.change(&mut mappings.get(), |seen| seen.terminate(target)) {
      DebugEvents { publish: |event| event_stream.publish(event), name: &name, enabled: debug }
        .terminated(target, unregisters);
    }
  }
}

/// The debug events that `ActorClassificationUnsubscriber` publishes.
struct DebugEvents<'a, F> {
  publish: F,
  name: &'a str,
  enabled: bool,
}

impl<F: Fn(Debug)> DebugEvents<'_, F> {
  fn registered(&self, subscriber: &ActorRef) {
    if self.enabled {
      self.publish(&format!("registered watch for {} in {}", subscriber.path(), self.name));
    }
  }

  fn terminated(&self, subscriber: &ActorRef, unregisters: Unregisters) {
    if self.enabled {
      let path = subscriber.path();
      self.publish(&format!("actor {path} has terminated, unsubscribing it from {}", self.name));
      self.unregistered(subscriber, unregisters);
    }
  }

  /// Reports each `Unregister` that the unsubscriber processes.
  fn unregistered(&self, subscriber: &ActorRef, (sequence, pairs): Unregisters) {
    if pairs == 0 || !sequence.emits_unregister_debug(self.enabled) {
      return;
    }
    let unregistered = format!("unregistered watch of {} in {}", subscriber.path(), self.name);
    for _ in 0..pairs {
      self.publish(&unregistered);
    }
  }

  fn publish(&self, line: &str) {
    (self.publish)(Debug::new(self.name.to_string(), DEBUG_LOG_CLASS, line));
  }
}
