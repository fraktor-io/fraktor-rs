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
// Copyright (C) 2019-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The stream that delivers events to their subscribers.

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{any::Any, mem, time::Duration};
use portable_atomic::{AtomicU8, AtomicUsize, Ordering};

use fraktor_actor_port::sync::{LockFactory, RawLock};

use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, WeakActorSystem},
    logging::{
      filter::{DefaultLoggingFilter, LoggingFilter, LoggingFilterSetup},
      Debug, Error, Info, LogEvent, LogLevel, Warning,
    },
    setup::ActorSystemSetup,
    Terminated, UnhandledMessage,
  },
  event::{event_stream_bus::EventStreamBusWeak, EventClass, EventStreamBus},
  execution_host,
  executor::{BoundaryGate, ShardBoundary},
  message::{Envelope, Message},
  sync::{Arc, LockCell, ReentrantCell, SetOnce, SpinLockFactory},
};

#[cfg(test)]
#[path = "event_stream_test.rs"]
mod tests;

/// The source that the stream reports in its own debug events.
pub(super) const LOG_SOURCE: &str = "EventStream";

/// The class the ported debug events report, standing in for the `Class` of the
/// stream that Pekko names.
pub(super) const DEBUG_LOG_CLASS: i32 = 0;

/// The name of the handle that watches the subscribers of the stream.
const UNSUBSCRIBER_NAME: &str = "eventStreamUnsubscriber";

/// The source that the unsubscriber reports in its debug events
/// (`event/EventStreamUnsubscriber.scala:44,56,63,92`).
const UNSUBSCRIBER_LOG_SOURCE: &str = "EventStreamUnsubscriber";

/// The interval that names one unsubscriber apart from the next.
static UNSUBSCRIBER_ID: AtomicUsize = AtomicUsize::new(1);

/// The name of the handle that turns unhandled messages into debug events.
const UNHANDLED_FORWARDER_NAME: &str = "UnhandledMessageForwarder";

/// A notice that asks the executor to register or drop the watch on a
/// subscriber, delivered through the shard boundary.
///
/// The stream posts this instead of watching at once, so subscribing
/// never borrows the executor: a subscription made from inside an actor,
/// or from another thread while the executor is lent, cannot panic on
/// the borrow. The executor reads the subscription table again when the
/// notice is delivered and only then watches or unwatches.
pub(crate) struct UnsubscriberNotice {
  /// The unsubscriber that watches the subscriber.
  pub(crate) unsubscriber: ActorRef,
  /// The subscriber the notice is about.
  pub(crate) subscriber: ActorRef,
  /// Whether the notice registers a subscription (`true`) or reports
  /// one that may have ended (`false`).
  pub(crate) register: bool,
  /// The subscription table the executor rechecks at delivery.
  pub(crate) bus: EventStreamBusWeak,
}

/// The event stream of an actor system.
///
/// Mirrors `org.apache.pekko.event.EventStream`: a subscriber registers for a
/// channel and receives every event whose class is that channel or a declared
/// subclass of it. A subscription to [`EventClass::any`] receives every event.
/// Cloning the handle shares the subscribers, as reaching the stream of the
/// system does in Pekko.
///
/// The stream is a value of the system rather than an actor. A publish hands
/// the concrete event to each subscriber through its handle, so a subscriber
/// can recover the event's type, which is what a test probe does with the debug
/// events of an event bus.
///
/// Besides the subscription table, the stream owns the pieces that Pekko starts
/// during `ActorSystem` start-up: the unsubscriber that watches subscribers, the
/// default loggers and their level, and the forwarder for unhandled messages.
/// The unsubscriber of a system's stream starts during the system's
/// start-up; the loggers and the forwarder still start on request,
/// because the goal does not read the configuration text that turns
/// them on.
#[derive(Clone)]
pub struct EventStream {
  /// The system of the stream. The slot is empty while that system is being
  /// made, since the stream is one of its first parts.
  owner: Arc<SetOnce<StreamOwner>>,
  pub(super) bus: EventStreamBus,
  pub(super) log_level: Arc<AtomicU8>,
  pub(super) debug: bool,
  boundary: Option<Arc<dyn ShardBoundary>>,
  pub(super) setup: Arc<LockCell<StreamSetup>>,
  pub(super) logging_guard: Arc<ReentrantCell<()>>,
}

/// What a stream reaches its system by.
struct StreamOwner {
  system: WeakActorSystem,
  /// The gate of the system, or `None` when the system was gone already.
  gate: Option<BoundaryGate>,
}

impl StreamOwner {
  fn new(system: WeakActorSystem) -> Self {
    let gate = system.boundary_gate();
    Self { system, gate }
  }
}

impl EventStream {
  /// Creates a stream for `system` with the built-in log classes declared.
  ///
  /// Mirrors `EventStream(sys, debug)`: `debug` decides whether the stream
  /// publishes a debug event for the life cycle of its subscribers. The stream
  /// starts with `Error`, `Warning`, `Info`, and `Debug` declared as subclasses
  /// of `dyn LogEvent`. A subscription to `EventClass::of::<dyn LogEvent>()`
  /// receives those four types and any additional child types you explicitly
  /// register with [`Self::declare_subclass`]. A stream owned by a system and
  /// one made directly both get these links, and clones share them.
  pub fn new(system: WeakActorSystem, debug: bool) -> Self {
    // The boundary is taken once, here: the handle the system was
    // created with holds it in weak form, so taking it never borrows
    // the executor, and a stream made on another thread while the
    // executor runs cannot panic on that borrow. A system that is
    // already gone leaves the stream without a boundary, and a stream
    // whose system goes away keeps the boundary it took, whose posts
    // are discarded once the boundary is closed.
    let boundary = system.shard_boundary();
    let owner = StreamOwner::new(system);
    let guard_lock = owner.gate.as_ref().and_then(BoundaryGate::new_lock);
    let stream = Self::without_system(boundary, guard_lock.unwrap_or_else(|| SpinLockFactory.new_lock()), debug);
    stream.join(owner);
    stream
  }

  /// Creates the stream of a system that is still being made on `boundary`.
  ///
  /// Pekko's system makes its stream before anything that uses it
  /// (`ActorSystem.scala:984`). One can publish and subscribe at once. What
  /// needs an actor of the system panics until [`Self::join_system`], as it
  /// throws in Pekko until the system has its provider (`:998`).
  pub(crate) fn before_system(boundary: &Arc<dyn ShardBoundary>, guard_lock: Box<dyn RawLock>, debug: bool) -> Self {
    Self::without_system(Some(Arc::clone(boundary)), guard_lock, debug)
  }

  /// Gives a stream made by [`Self::before_system`] its system.
  pub(crate) fn join_system(&self, system: WeakActorSystem) {
    self.join(StreamOwner::new(system));
  }

  fn join(&self, owner: StreamOwner) {
    assert!(self.owner.set(Box::new(owner)).is_ok(), "the event stream has a system already");
  }

  fn without_system(boundary: Option<Arc<dyn ShardBoundary>>, guard_lock: Box<dyn RawLock>, debug: bool) -> Self {
    let bus = EventStreamBus::new();
    bus.set_debug(debug);
    let setup = Arc::new(LockCell::new(SpinLockFactory.new_lock(), "EventStream::setup", StreamSetup::new()));
    let logging_guard = Arc::new(ReentrantCell::new(guard_lock, "the logging guard of the event stream", ()));
    let stream = Self {
      owner: Arc::new(SetOnce::new()),
      bus,
      log_level: Arc::new(AtomicU8::new(0)),
      debug,
      boundary,
      setup,
      logging_guard,
    };
    // The four log levels are subclasses of the `dyn LogEvent` channel, as
    // Pekko's `Logging` class hierarchy declares. Registering them here gives
    // both a system-owned stream and a directly made one the same links before
    // any subscriber can arrive.
    stream.declare_subclass::<Error, dyn LogEvent>();
    stream.declare_subclass::<Warning, dyn LogEvent>();
    stream.declare_subclass::<Info, dyn LogEvent>();
    stream.declare_subclass::<Debug, dyn LogEvent>();
    stream
  }

  /// Returns the system of the stream.
  ///
  /// # Panics
  ///
  /// Panics while the system is still being made.
  pub(super) fn system(&self) -> &WeakActorSystem {
    match self.owner.get() {
      | Some(owner) => &owner.system,
      | None => panic!("the actor system of the event stream is still being made and has no actors yet"),
    }
  }

  /// Publishes `event` to every subscriber of the class of `E`.
  ///
  /// Mirrors `EventStream.publish`: each matching subscriber receives the
  /// event. The event keeps its concrete type on the way, so a subscriber can
  /// name `E` and recover it.
  pub fn publish<E: Any + Send + Sync>(&self, event: E) {
    self.bus.publish(event);
  }

  /// Returns a function that reads the level the default loggers listen to,
  /// without keeping the stream alive.
  ///
  /// Mirrors the `() => eventStream.logLevel` that `DefaultLoggingFilter`
  /// keeps. A stream that is gone has no level unless a thread failure handler
  /// retains [`Self::log_level_handle`].
  pub(crate) fn log_level_source(&self) -> impl Fn() -> Option<LogLevel> + Send + Sync + 'static {
    let level = Arc::downgrade(&self.log_level);
    move || level.upgrade().and_then(|level| decode_log_level(level.load(Ordering::Acquire)))
  }

  /// Returns a strong handle to the stream's log-level slot so a thread that
  /// outlives the system keeps [`DefaultLoggingFilter`] able to read the last
  /// configured level without retaining the stream or its actors.
  pub(crate) fn log_level_handle(&self) -> Arc<AtomicU8> {
    Arc::clone(&self.log_level)
  }

  /// Makes the filter of the system's logs with the [`LoggingFilterSetup`] in
  /// `setup`, or the default one when `setup` names none.
  ///
  /// Mirrors how `ActorSystemImpl` builds `logFilter` from
  /// `pekko.logging-filter` with the settings and the event stream
  /// (`ActorSystem.scala:987-990`).
  pub(crate) fn make_logging_filter(&self, setup: &ActorSystemSetup) -> Arc<dyn LoggingFilter> {
    match setup.get::<LoggingFilterSetup>() {
      | Some(filter_setup) => filter_setup.create(self),
      | None => self.default_logging_filter(),
    }
  }

  /// Makes `filter` the one that the system's actor logs ask.
  ///
  /// A filter of the user may own this stream, which then owns the filter too,
  /// until [`Self::stop_default_loggers`] lets go of it. So this waits until
  /// the system exists that will stop its loggers.
  pub(crate) fn set_logging_filter(&self, filter: Arc<dyn LoggingFilter>) {
    let replaced = self.setup.with(|setup| setup.logging_filter.replace(filter));
    drop(replaced);
  }

  fn default_logging_filter(&self) -> Arc<dyn LoggingFilter> {
    Arc::from(Box::new(DefaultLoggingFilter::new(self)) as Box<dyn LoggingFilter>)
  }

  /// Returns the filter the system's actor logs ask: the one the system set,
  /// or a [`DefaultLoggingFilter`] that follows this stream's level.
  pub fn logging_filter(&self) -> Arc<dyn LoggingFilter> {
    let configured = self.setup.with(|setup| setup.logging_filter.clone());
    configured.unwrap_or_else(|| self.default_logging_filter())
  }

  /// Keeps callbacks from extending the lifetime of this stream's subscribers.
  pub(crate) fn downgrade(&self) -> EventStreamBusWeak {
    self.bus.downgrade()
  }

  /// Returns a handle to the shared subscription table.
  pub(crate) fn bus(&self) -> EventStreamBus {
    self.bus.clone()
  }

  /// Subscribes `subscriber` to `event_class`.
  ///
  /// Mirrors `EventStream.subscribe`: the first subscription answers `true` and
  /// a repeated one answers `false` without registering again. With debugging
  /// on it publishes the subscription as a debug event. Whether debugging
  /// is on or not, it tells the unsubscriber, when one is running, so the
  /// unsubscriber watches the subscriber and the subscription ends when
  /// the subscriber terminates; a repeated subscription tells it again.
  ///
  /// # Panics
  ///
  /// Panics with `subscriber is null` when `subscriber` is `None`, as Pekko
  /// throws `IllegalArgumentException` for a null subscriber.
  pub fn subscribe(&self, subscriber: Option<ActorRef>, event_class: EventClass) -> bool {
    let subscriber = EventStreamBus::require_subscriber(subscriber);
    if self.debug {
      let subscribing = format!("subscribing {subscriber} to channel {event_class}");
      self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &subscribing));
    }
    let added = self.bus.subscribe(Some(subscriber.clone()), event_class);
    self.register_with_unsubscriber(&subscriber);
    added
  }

  /// Removes the subscription of `subscriber` from `event_class`.
  ///
  /// Mirrors `EventStream.unsubscribe`: the call answers whether the table
  /// changed, stops watching the subscriber when it no longer holds any
  /// subscription, and then publishes the removal as a debug event. The
  /// unregister goes out before the debug event, as in Pekko, so a debug
  /// recipient that fails cannot keep the subscriber watched.
  ///
  /// # Panics
  ///
  /// Panics with `subscriber is null` when `subscriber` is `None`.
  pub fn unsubscribe(&self, subscriber: Option<ActorRef>, event_class: EventClass) -> bool {
    let subscriber = EventStreamBus::require_subscriber(subscriber);
    let changed = self.bus.unsubscribe(&subscriber, event_class);
    self.unregister_if_no_more_subscribed_channels(&subscriber);
    if self.debug {
      let unsubscribing = format!("unsubscribing {subscriber} from channel {event_class}");
      self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &unsubscribing));
    }
    changed
  }

  /// Removes every subscription of `subscriber`.
  ///
  /// Mirrors `EventStream.unsubscribe(subscriber)`: it stops watching the
  /// subscriber, then publishes the removal, in Pekko's order.
  ///
  /// # Panics
  ///
  /// Panics with `subscriber is null` when `subscriber` is `None`.
  pub fn unsubscribe_all(&self, subscriber: Option<ActorRef>) {
    let subscriber = EventStreamBus::require_subscriber(subscriber);
    self.bus.unsubscribe_all(&subscriber);
    self.unregister_if_no_more_subscribed_channels(&subscriber);
    if self.debug {
      publish_unsubscribing_from_all_channels(&self.bus, &subscriber);
    }
  }

  /// Records that `Child` is a subclass of `Parent`.
  ///
  /// Rust has no run-time class hierarchy, so a stream declares the links that
  /// Pekko reads from `Class.isAssignableFrom` (an environment difference,
  /// `docs/pekko-differences/570-event-stream-declare-subclass.yaml`, #570).
  /// `Parent` may be an unsized trait object, which names one channel for every
  /// type declared below it; [`EventStream::new`] already declares `Error`,
  /// `Warning`, `Info`, and `Debug` under `dyn LogEvent`, so only further event
  /// kinds need a call here.
  pub fn declare_subclass<Child: 'static, Parent: ?Sized + 'static>(&self) {
    self.bus.declare_subclass(EventClass::of::<Child>(), EventClass::of::<Parent>());
  }

  /// Starts the handle that watches the subscribers of the stream.
  ///
  /// Mirrors `EventStream.startUnsubscriber`: the handle receives a
  /// `Terminated` for each subscriber it watches and removes that subscriber
  /// from the stream. Starting it a second time changes nothing.
  ///
  /// # Panics
  ///
  /// Panics when the factory of a
  /// [`LoggingFilterSetup`](crate::kernel::actor::logging::filter::LoggingFilterSetup)
  /// calls it: the system that makes the filter has no actors yet. Pekko throws
  /// there too, since it makes the provider after the filter
  /// (`ActorSystem.scala:987, 998`).
  pub fn start_unsubscriber(&self) {
    if self.setup.with(|setup| setup.unsubscriber.is_some()) {
      return;
    }
    let unsubscriber = self.make_unsubscriber_ref();
    if let Ok(subscribers) = self.install_unsubscriber_once(unsubscriber.clone()) {
      if self.debug {
        let registering = format!("registering unsubscriber with {LOG_SOURCE}");
        self.publish(Debug::new(String::from(UNSUBSCRIBER_LOG_SOURCE), DEBUG_LOG_CLASS, &registering));
      }
      self.register_initial_subscribers(unsubscriber, subscribers);
    }
  }

  /// Creates the handle that watches the subscribers of the stream.
  ///
  /// The handle receives a `Terminated` for each subscriber it watches
  /// and removes that subscriber from the stream. Creating it borrows
  /// the executor, as creating any function reference does; installing
  /// it and registering the subscribers already present do not.
  ///
  /// Following `EventStreamUnsubscriber.scala:60-64`, the record that names
  /// the termination is published before the removal and the record of the
  /// removal from all channels after it.
  fn make_unsubscriber_ref(&self) -> ActorRef {
    let bus = self.bus.clone();
    let debug = self.debug;
    let name = format!("{UNSUBSCRIBER_NAME}-{}", UNSUBSCRIBER_ID.fetch_add(1, Ordering::Relaxed));
    self.system().unsubscriber_ref(&name, &self.bus.downgrade(), move |_sender: Option<&ActorRef>, message: Message| {
      let Some(terminated) = message.downcast_ref::<Terminated>() else {
        return;
      };
      let target = terminated.target().clone();
      if debug {
        let unsubscribe = format!("unsubscribe {target} from {LOG_SOURCE}, because it was terminated");
        bus.publish(Debug::new(String::from(UNSUBSCRIBER_LOG_SOURCE), DEBUG_LOG_CLASS, &unsubscribe));
      }
      bus.unsubscribe_all(&target);
      if debug {
        publish_unsubscribing_from_all_channels(&bus, &target);
      }
      if debug && !bus.has_subscriptions(&target) {
        let unwatching = format!("unwatching {target}, since has no subscriptions");
        bus.publish(Debug::new(String::from(UNSUBSCRIBER_LOG_SOURCE), DEBUG_LOG_CLASS, &unwatching));
      }
    })
  }

  /// Starts the unsubscriber for the system's own start-up.
  ///
  /// Creates and installs the handle and returns it with the
  /// subscribers present at that moment. The caller registers the
  /// watches itself, inside a borrow of the executor it already holds,
  /// before the system is published, so a freshly created system has
  /// no registration notice waiting at its boundary.
  ///
  /// The configured loggers start before this runs, and one of them may
  /// already have called [`Self::start_unsubscriber`]. Starting again changes
  /// nothing then: the installed handle is returned with no subscribers, since
  /// that call registered them.
  pub(crate) fn start_unsubscriber_at_system_start(&self) -> (ActorRef, Vec<ActorRef>) {
    if let Some(present) = self.setup.with(|setup| setup.unsubscriber.clone()) {
      return (present, Vec::new());
    }
    let unsubscriber = self.make_unsubscriber_ref();
    match self.install_unsubscriber_once(unsubscriber.clone()) {
      | Ok(subscribers) => {
        if self.debug {
          let registering = format!("registering unsubscriber with {LOG_SOURCE}");
          self.publish(Debug::new(String::from(UNSUBSCRIBER_LOG_SOURCE), DEBUG_LOG_CLASS, &registering));
        }
        (unsubscriber, subscribers)
      },
      | Err(present) => (present, Vec::new()),
    }
  }

  /// Uses `unsubscriber` as the handle that watches subscribers.
  ///
  /// Mirrors `EventStream.initUnsubscriber`: a handle the check installs
  /// answers `true`, and a handle refused because another is already
  /// installed answers `false`. Only the caller that installs publishes
  /// the initial subscribers and the initialization Debug event; a
  /// refused caller registers nothing and, with debugging on, publishes
  /// one Debug event that names the installed handle instead.
  pub fn init_unsubscriber(&self, unsubscriber: ActorRef) -> bool {
    // A stream made from the handle of a system that is already gone
    // has no system: Pekko answers `false` when `sys` is null
    // (EventStream.scala:105-107), without installing the handle.
    if self.boundary.is_none() {
      return false;
    }
    match self.install_unsubscriber_once(unsubscriber.clone()) {
      | Ok(subscribers) => {
        if self.debug {
          let initialized = format!(
            "initialized unsubscriber to: {unsubscriber}, registering {} initial subscribers with it",
            subscribers.len()
          );
          self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &initialized));
        }
        self.register_initial_subscribers(unsubscriber, subscribers);
        true
      },
      | Err(present) => {
        if self.debug {
          let ignored = format!("not using unsubscriber {unsubscriber}, because already initialized with {present}");
          self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &ignored));
        }
        false
      },
    }
  }

  /// Names the caller's execution context for the logging guard: the one
  /// the execution host names, or else the one the boundary names.
  pub(crate) fn context(&self) -> Option<usize> {
    execution_host::context_id().or_else(|| self.boundary.as_ref().and_then(|boundary| boundary.reentry_context_id()))
  }

  /// Starts the handle that turns unhandled messages into debug events.
  ///
  /// Mirrors the `UnhandledMessageForwarder` that
  /// `LoggingBus.startDefaultLoggers` installs: it subscribes to
  /// [`UnhandledMessage`](crate::kernel::actor::UnhandledMessage) and publishes
  /// a `Debug` that names the sender, the message, and the recipient.
  ///
  /// Starting it again changes nothing, as Pekko's second `systemActorOf`
  /// with the same name is refused: the check and the mark share one lock,
  /// so callers that start it at once still start one forwarder.
  pub fn start_unhandled_message_forwarder(&self) {
    if self.setup.with(|setup| mem::replace(&mut setup.forwarder_started, true)) {
      return;
    }
    let bus = self.bus.downgrade();
    let forwarder =
      self.system().function_ref(UNHANDLED_FORWARDER_NAME, move |_sender: Option<&ActorRef>, message: Message| {
        let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() else {
          return;
        };
        let source = unhandled.recipient().path().to_string();
        let message = unhandled.message();
        let message_text = match message.downcast_ref::<&'static str>() {
          | Some(text) => (*text).to_string(),
          | None => match message.downcast_ref::<String>() {
            | Some(text) => text.clone(),
            | None => format!("{message:?}"),
          },
        };
        let text = format!("unhandled message from {}: {message_text}", unhandled.sender());
        bus.publish(Debug::new(source, unhandled.recipient().unhandled_log_class(), &text));
      });
    self.bus.subscribe(Some(forwarder), EventClass::of::<UnhandledMessage>());
  }

  /// Posts the registration notice for each of `subscribers` to
  /// `unsubscriber`, one notice each.
  ///
  /// The table is already read when this is called, so no lock is held
  /// while the notices are posted. A subscription that races the read
  /// can post the same registration twice; registering a subscriber
  /// twice is harmless, because the executor watches it once and
  /// [`Self::unsubscribe_all`] removes it once whether the notice
  /// arrives once or twice. A subscriber that has stopped before its
  /// notice is delivered converges the same way.
  fn register_initial_subscribers(&self, unsubscriber: ActorRef, subscribers: Vec<ActorRef>) {
    for subscriber in subscribers {
      self.notify_unsubscriber(unsubscriber.clone(), &subscriber, true);
    }
  }

  /// Installs `unsubscriber` as the handle that watches subscribers and
  /// returns the subscribers present at that moment.
  ///
  /// The check for an already installed handle and the write that
  /// installs this one share a single `setup` guard, so only one caller
  /// can install a handle even when several call at once. The guard is
  /// released before the table is read, so this never holds `setup`
  /// and the subscription table at the same time. An installed handle
  /// is returned to a refused caller instead of being replaced.
  fn install_unsubscriber_once(&self, unsubscriber: ActorRef) -> Result<Vec<ActorRef>, ActorRef> {
    let installed = self.setup.with(|setup| match setup.unsubscriber.as_ref() {
      | Some(present) => Err(present.clone()),
      | None => {
        setup.unsubscriber = Some(unsubscriber);
        Ok(())
      },
    });
    installed?;
    Ok(self.bus.subscribers())
  }

  /// Posts the registration notice for `subscriber` through the gate of the
  /// system: to the pool when the default dispatcher has an executor, and to
  /// the boundary otherwise.
  ///
  /// Posting never borrows the executor, so a subscription made from
  /// inside an actor or from another thread cannot panic on the
  /// borrow. A stream without a boundary posts nothing.
  fn notify_unsubscriber(&self, unsubscriber: ActorRef, subscriber: &ActorRef, register: bool) {
    let Some(boundary) = &self.boundary else {
      return;
    };
    let notice = UnsubscriberNotice {
      unsubscriber: unsubscriber.clone(),
      subscriber: subscriber.clone(),
      register,
      bus: self.bus.downgrade(),
    };
    let envelope = Envelope::new(unsubscriber.clone(), Message::new(notice), unsubscriber);
    // The executor holds a `Terminated` for the unsubscriber while a notice
    // posted before it is not handled yet.
    self.bus.notice_posted();
    match self.owner.get().and_then(|owner| owner.gate.as_ref()) {
      | Some(gate) => gate.post(&**boundary, envelope),
      | None => boundary.post(envelope),
    }
  }

  pub(super) fn register_with_unsubscriber(&self, subscriber: &ActorRef) {
    let unsubscriber = self.setup.with(|setup| setup.unsubscriber.clone());
    let Some(unsubscriber) = unsubscriber else {
      return;
    };
    self.notify_unsubscriber(unsubscriber, subscriber, true);
  }

  pub(super) fn unregister_if_no_more_subscribed_channels(&self, subscriber: &ActorRef) {
    if self.bus.has_subscriptions(subscriber) {
      return;
    }
    let unsubscriber = self.setup.with(|setup| setup.unsubscriber.clone());
    let Some(unsubscriber) = unsubscriber else {
      return;
    };
    self.notify_unsubscriber(unsubscriber, subscriber, false);
  }
}

/// Publishes the record that `subscriber` was unsubscribed from all channels.
///
/// Shared by [`EventStream::unsubscribe_all`] and the `Terminated` handler of the
/// unsubscriber so both report the removal the same way, as `EventStream.scala`
/// does for every full unsubscribe.
fn publish_unsubscribing_from_all_channels(bus: &EventStreamBus, subscriber: &ActorRef) {
  let unsubscribing = format!("unsubscribing {subscriber} from all channels");
  bus.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &unsubscribing));
}

/// The pieces the stream starts on request, besides its subscribers.
pub(super) struct StreamSetup {
  unsubscriber: Option<ActorRef>,
  pub(super) loggers: Vec<ActorRef>,
  pub(super) stdout_log_level: LogLevel,
  pub(super) logger_startup_timeout: Duration,
  pub(super) next_logger_id: usize,
  forwarder_started: bool,
  pub(super) logging_filter: Option<Arc<dyn LoggingFilter>>,
}

impl StreamSetup {
  fn new() -> Self {
    Self {
      unsubscriber: None,
      loggers: Vec::new(),
      stdout_log_level: LoggingSettings::defaults().stdout_log_level(),
      logger_startup_timeout: LoggingSettings::defaults().logger_startup_timeout(),
      next_logger_id: 0,
      forwarder_started: false,
      logging_filter: None,
    }
  }
}

pub(super) fn encode_log_level(level: Option<LogLevel>) -> u8 {
  match level {
    | None => 0,
    | Some(LogLevel::Off) => 1,
    | Some(LogLevel::Error) => 2,
    | Some(LogLevel::Warning) => 3,
    | Some(LogLevel::Info) => 4,
    | Some(LogLevel::Debug) => 5,
  }
}

pub(super) fn decode_log_level(encoded: u8) -> Option<LogLevel> {
  match encoded {
    | 1 => Some(LogLevel::Off),
    | 2 => Some(LogLevel::Error),
    | 3 => Some(LogLevel::Warning),
    | 4 => Some(LogLevel::Info),
    | 5 => Some(LogLevel::Debug),
    | _ => None,
  }
}
