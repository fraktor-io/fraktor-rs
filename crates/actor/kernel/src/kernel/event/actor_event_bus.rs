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
use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::logging::Debug;
use crate::kernel::actor::Terminated;
use crate::kernel::event::actor_event_bus_mappings::{Mappings, SharedMappings};
use crate::kernel::event::EventStream;
use crate::kernel::message::{Message, UntakenMessage};
use crate::kernel::sync::Arc;
use crate::kernel::sync::SpinLockFactory;
use fraktor_actor_domain::event::NotificationSequence;
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "actor_event_bus_test.rs"]
mod tests;

/// The class the ported debug events report, standing in for the `Class` of the
/// unsubscriber that Pekko names.
const DEBUG_LOG_CLASS: i32 = 0;

/// The source that the unsubscriber reports in its debug events
/// (`event/ActorClassificationUnsubscriber.scala:40,47,58,69`).
const UNSUBSCRIBER_LOG_SOURCE: &str = "ActorClassificationUnsubscriber";

/// The name of the reference that watches the subscribers of other systems,
/// after that of Pekko's unsubscriber
/// (`event/ActorClassificationUnsubscriber.scala:97-99`).
const FOREIGN_WATCHER_NAME: &str = "actorClassificationUnsubscriber";

/// The number that tells one watcher from the next
/// (`event/ActorClassificationUnsubscriber.scala:84`).
static FOREIGN_WATCHER_ID: AtomicUsize = AtomicUsize::new(1);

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
///
/// A system tells its callbacks only of its own actors. Pekko's unsubscriber
/// watches a subscriber wherever it lives, with `context.watch(actor)`
/// (`event/ActorClassificationUnsubscriber.scala:44-50`). So a function
/// reference below `/system` watches the subscribers of other systems and
/// passes their `Terminated` to the same callback. The bus makes it for the
/// first of them, as Pekko's `unsubscriber` is lazy
/// (`event/EventBus.scala:305-306`). A removal ends the watch in the other
/// system too, and the reference stops with the bus, since nobody else can
/// stop it. So a subscriber keeps no part of a bus it has left or that is gone.
/// The bus never makes a second one. Once the end of the system has stopped it,
/// nobody watches a new subscriber of another system, as Pekko's bus goes on
/// telling a stopped unsubscriber (`event/EventBus.scala:419-430`).
///
/// An actor leaves the bus step by step, as in Pekko: first as a classifier,
/// and then one classifier after the other. A `publish` in between still
/// reaches it through those that are left. A watch begins after the debug
/// event of a registration and ends after that of a removal, as
/// `context.watch` and `context.unwatch` do. So a listener that panics at such
/// an event stops what comes after it, and undoes nothing that came before.
pub struct ActorEventBus<E: Clone + Send + Sync + 'static> {
  system: WeakActorSystem,
  event_stream: EventStream,
  name: String,
  debug: bool,
  classify: Box<dyn Fn(&E) -> ActorRef>,
  mappings: Arc<SharedMappings>,
  /// The state this bus saw last, which may have been replaced since.
  seen: Arc<Mappings>,
  /// Watches the subscribers of other systems, once there is one.
  foreign_watcher: Option<ActorRef>,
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
    let bus = Self {
      system,
      event_stream,
      name: name.to_string(),
      debug,
      classify: Box::new(classify),
      seen: mappings.get(),
      mappings,
      foreign_watcher: None,
    };
    bus.debug_events().started();
    bus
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
  /// table without starting a watch. So does the end of the system of the bus
  /// for a subscriber of another system: the unsubscriber has stopped, and
  /// `Register` goes to the dead letters. That pair stays until it is
  /// unsubscribed.
  ///
  /// # Panics
  ///
  /// Panics when the system of the bus is gone, unless a subscriber of another
  /// system had its watch before. Panics as well when that system
  /// has ended or `/system` is going down and `subscriber` is the first one of
  /// another system: starting the lazy unsubscriber fails then in Pekko, too,
  /// after the pair is in the table (`event/EventBus.scala:316,419-422`).
  pub fn subscribe(&mut self, subscriber: ActorRef, to: ActorRef) -> bool {
    let Some(registers) = self.mappings.change(&mut self.seen, |seen| seen.associate(&to, &subscriber)) else {
      return false;
    };
    if registers && self.reaches_unsubscriber(&subscriber) {
      self.debug_events().registered(&subscriber);
      // The callback finds the subscriber once it is watched. One that stopped
      // before that is found stopped now.
      let watches = self.mappings.change(&mut self.seen, |seen| seen.watch(&subscriber)).is_some();
      if watches {
        if !self.system.is_actor_terminated(&subscriber) {
          self.watch_foreign(&subscriber);
        } else if self.unwatch(&subscriber) {
          self.debug_events().terminated(&subscriber);
          self.unsubscribe_all(&subscriber);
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
  /// `:427-430`). Processing the message reports `unregistered watch`, with
  /// debugging enabled, and then ends the watch. A sequence gap leaves the watch
  /// unchanged (`ActorClassificationUnsubscriber.scala:55-64`).
  pub fn unsubscribe(&mut self, subscriber: &ActorRef, from: &ActorRef) -> bool {
    let Some(sequence) = self.mappings.change(&mut self.seen, |seen| seen.dissociate_pair(from, subscriber)) else {
      return false;
    };
    self.unregister(subscriber, sequence);
    true
  }

  /// Removes this actor both as a classifier and as a subscriber of every classifier.
  ///
  /// Pekko removes the classifier first (`EventBus.scala:332-364,412-414`).
  /// Even an empty classifier consumes a sequence number without notifying the
  /// unsubscriber. It then stashes this call's unregister notifications and all
  /// later watch changes. Otherwise each removed pair produces one unregister
  /// notification, and unrelated subscriptions keep their watches. The
  /// notifications are processed after the last removal.
  pub fn unsubscribe_all(&mut self, subscriber: &ActorRef) {
    for sequence in self.mappings.dissociate(&mut self.seen, subscriber) {
      self.unregister(subscriber, sequence);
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
    let system = || self.system.boundary_gate()?.system_tables();
    UntakenMessage::new(Message::new(event.clone()), &system).lend(|message| {
      for recipient in self.seen.subscribers_of(&classifier) {
        recipient.tell(message.clone(), recipient.no_sender());
      }
    });
  }

  /// Returns the name the bus reports in its debug events.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns whether somebody handles a `Register` or an `Unregister` of
  /// `subscriber`. Nobody does for one of another system once the reference that
  /// watches those has stopped.
  fn reaches_unsubscriber(&self, subscriber: &ActorRef) -> bool {
    let has_ended = self.foreign_watcher.as_ref().is_some_and(ActorRef::is_terminated);
    let mut is_own = false;
    if has_ended {
      self.system.if_present(|system| is_own = system.owns(subscriber));
    }
    !has_ended || is_own
  }

  /// Processes one `Unregister`, unless a sequence gap stashes it.
  fn unregister(&mut self, subscriber: &ActorRef, sequence: NotificationSequence) {
    if self.reaches_unsubscriber(subscriber) {
      self.debug_events().unregistered(subscriber, sequence);
    }
    if sequence.processes_notifications() {
      self.unwatch(subscriber);
    }
  }

  /// Ends the watch of `subscriber`, and answers whether there was one.
  fn unwatch(&mut self, subscriber: &ActorRef) -> bool {
    let watched = self.mappings.change(&mut self.seen, |seen| seen.unwatch(subscriber)).is_some();
    if let Some(watcher) = self.foreign_watcher.as_ref().filter(|_| watched) {
      self.system.if_present(|system| {
        if !system.owns(subscriber) {
          system.unwatch(watcher, subscriber);
        }
      });
    }
    watched
  }

  /// Watches `subscriber` when it belongs to another system. One that stops
  /// before the `Watch` arrives answers it with its end.
  ///
  /// The end arrives on the thread on which the subscriber stops. What a
  /// listener raises there is a failure of the bus. So the system of the bus
  /// reports it, as it does for its own subscribers, and the other system stops
  /// the subscriber as usual.
  fn watch_foreign(&mut self, subscriber: &ActorRef) {
    if self.system.owns(subscriber) {
      return;
    }
    let watcher = self.foreign_watcher.get_or_insert_with(|| {
      let name = format!("{FOREIGN_WATCHER_NAME}-{}", FOREIGN_WATCHER_ID.fetch_add(1, Ordering::Relaxed));
      let ended = termination_callback(&self.mappings, &self.event_stream, &self.name, self.debug);
      let home = self.system.clone();
      self.system.function_ref(&name, move |_: Option<&ActorRef>, message: Message| {
        if let Some(terminated) = message.downcast_ref::<Terminated>() {
          home.run_termination_callback(|| ended(terminated.target()));
        }
      })
    });
    self.system.watch(watcher, subscriber);
  }

  fn debug_events(&self) -> DebugEvents<'_, impl Fn(Debug) + '_> {
    DebugEvents { publish: |event| self.event_stream.publish(event), name: &self.name, enabled: self.debug }
  }
}

impl<E: Clone + Send + Sync + 'static> Drop for ActorEventBus<E> {
  /// Stops the reference that watches the subscribers of other systems, which
  /// ends its watches.
  fn drop(&mut self) {
    if let Some(watcher) = self.foreign_watcher.take() {
      self.system.if_present(|system| {
        // The end of the system has stopped it already.
        if !system.is_actor_terminated(&watcher) {
          system.stop(&watcher);
        }
      });
    }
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
///
/// The removals that follow end no watch. The bus may have subscribed the
/// actor again meanwhile and watch it for that. It then finds the end itself.
fn termination_callback(
  mappings: &Arc<SharedMappings>,
  event_stream: &EventStream,
  name: &str,
  debug: bool,
) -> impl Fn(&ActorRef) + Send + Sync + 'static {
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
    let mut seen = mappings.get();
    if mappings.change(&mut seen, |seen| seen.unwatch(target)).is_none() {
      return;
    }
    let debug_events = DebugEvents { publish: |event| event_stream.publish(event), name: &name, enabled: debug };
    debug_events.terminated(target);
    for sequence in mappings.dissociate(&mut seen, target) {
      debug_events.unregistered(target, sequence);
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
  fn started(&self) {
    if self.enabled {
      self.publish(&format!("will monitor {}", self.name));
    }
  }

  fn registered(&self, subscriber: &ActorRef) {
    if self.enabled {
      self.publish(&format!("registered watch for {subscriber} in {}", self.name));
    }
  }

  fn terminated(&self, subscriber: &ActorRef) {
    if self.enabled {
      self.publish(&format!("actor {subscriber} has terminated, unsubscribing it from {}", self.name));
    }
  }

  /// Reports an `Unregister` that the unsubscriber processes.
  fn unregistered(&self, subscriber: &ActorRef, sequence: NotificationSequence) {
    if sequence.emits_unregister_debug(self.enabled) {
      self.publish(&format!("unregistered watch of {subscriber} in {}", self.name));
    }
  }

  fn publish(&self, line: &str) {
    (self.publish)(Debug::new(String::from(UNSUBSCRIBER_LOG_SOURCE), DEBUG_LOG_CLASS, line));
  }
}
