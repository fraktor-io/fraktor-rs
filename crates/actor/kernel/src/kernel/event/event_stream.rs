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

use crate::kernel::actor::address::AddressDisplay;
use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::any::Any;
use portable_atomic::{AtomicUsize, Ordering};

use fraktor_actor_kernel_domain::event::{LoggerInitReply, LoggerInitVerdict};
use fraktor_actor_port::sync::{LockFactory, RawLock};

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_id, next_actor_ref};
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::WaitDeadline;
use crate::kernel::actor::Status;
use crate::kernel::executor::FunctionBoundary;
#[cfg(feature = "blocking-api")]
use crate::kernel::pattern::AskError;
#[cfg(feature = "blocking-api")]
use crate::kernel::timing::timeout::Timeout;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, WeakActorSystem},
    error::{ActorCreationError, ConfigurationException},
    logging::{
      filter::{DefaultLoggingFilter, LoggingFilter, LoggingFilterSetup},
      std_out::StandardOutLogger,
      Debug, Error, Info, InitializeLogger, LogEvent, LogLevel, LoggerInitializationException, LoggerInitialized,
      LoggerSpec, LoggersSetup, Warning,
    },
    setup::ActorSystemSetup,
    supervision::ErrorCause,
    Terminated,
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

use crate::kernel::actor::UnhandledMessage;
/// The source that the stream reports in its own debug events.
use core::mem;
use core::time::Duration;
const LOG_SOURCE: &str = "EventStream";

/// The class the ported debug events report, standing in for the `Class` of the
/// stream that Pekko names.
const DEBUG_LOG_CLASS: i32 = 0;

/// The name of the handle that watches the subscribers of the stream.
const UNSUBSCRIBER_NAME: &str = "eventStreamUnsubscriber";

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
  bus: EventStreamBus,
  debug: bool,
  boundary: Option<Arc<dyn ShardBoundary>>,
  setup: Arc<LockCell<StreamSetup>>,
  logging_guard: Arc<ReentrantCell<()>>,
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
    let stream = Self { owner: Arc::new(SetOnce::new()), bus, debug, boundary, setup, logging_guard };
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
  fn system(&self) -> &WeakActorSystem {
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
  /// keeps. A stream that is gone has no level.
  pub(crate) fn log_level_source(&self) -> impl Fn() -> Option<LogLevel> + Send + Sync + 'static {
    let setup = Arc::downgrade(&self.setup);
    move || setup.upgrade().and_then(|setup| setup.with(|setup| setup.log_level))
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
      let subscribing = format!("subscribing {} to channel {}", subscriber.path(), event_class);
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
      let unsubscribing = format!("unsubscribing {} from channel {}", subscriber.path(), event_class);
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
        let unsubscribe = format!("unsubscribe {} from {LOG_SOURCE}, because it was terminated", target.path());
        bus.publish(Debug::new(String::from(UNSUBSCRIBER_NAME), DEBUG_LOG_CLASS, &unsubscribe));
      }
      bus.unsubscribe_all(&target);
      if debug {
        publish_unsubscribing_from_all_channels(&bus, &target);
      }
      if debug && !bus.has_subscriptions(&target) {
        let unwatching = format!("unwatching {}, since has no subscriptions", target.path());
        bus.publish(Debug::new(String::from(UNSUBSCRIBER_NAME), DEBUG_LOG_CLASS, &unwatching));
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
    let unsubscriber = self.make_unsubscriber_ref();
    match self.install_unsubscriber_once(unsubscriber.clone()) {
      | Ok(subscribers) => (unsubscriber, subscribers),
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
            "initialized unsubscriber to: {}, registering {} initial subscribers with it",
            unsubscriber.path(),
            subscribers.len()
          );
          self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &initialized));
        }
        self.register_initial_subscribers(unsubscriber, subscribers);
        true
      },
      | Err(present) => {
        if self.debug {
          let ignored = format!(
            "not using unsubscriber {}, because already initialized with {}",
            unsubscriber.path(),
            present.path()
          );
          self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &ignored));
        }
        false
      },
    }
  }

  /// Starts `loggers` and makes them listen to `level` and every more severe
  /// level.
  ///
  /// Mirrors `LoggingBus.startDefaultLoggers`: each logger receives
  /// `InitializeLogger` from a temporary reply address, as `addLogger` asks
  /// it with `actor ? InitializeLogger(this)`, so the logger's answer goes
  /// there rather than back to the logger, and its subscription is set to exactly the channels of
  /// the accepted levels, and `level` is remembered so a later
  /// [`EventStream::set_log_level`] can change the set. The accepted channels
  /// are subscribed and the channels `level` does not accept are unsubscribed,
  /// which is the same dropping side [`EventStream::set_log_level`] uses, so
  /// restarting an already started logger at a lower level leaves the
  /// subscription state a fresh start at that level would have. Applying the
  /// absolute set rather than [`EventStream::set_log_level`]'s difference from
  /// the saved level keeps a `set_log_level` made before any logger started
  /// from leaving the loggers subscribed to nothing.
  ///
  /// As in Pekko, the loggers and the level are saved together under the
  /// logging guard after the subscriptions are made, so a concurrent
  /// [`EventStream::set_log_level`] sees either the old pair or the new one.
  ///
  /// Each logger is asked and subscribed in turn, as `addLogger` does
  /// (`event/Logging.scala:216-243`): the stream waits
  /// [`LoggingSettings::logger_startup_timeout`] for the answer, publishes
  /// the Warning Pekko publishes when none comes, and stops at the first
  /// logger that does not answer [`LoggerInitialized`]. A build without the
  /// `blocking-api` feature cannot wait: it drives the system until it is
  /// idle and takes no answer by then as the timeout.
  ///
  /// # Errors
  ///
  /// Returns the [`ConfigurationException`] Pekko's `startDefaultLoggers`
  /// throws (`event/Logging.scala:179-184`), with the
  /// [`LoggerInitializationException`] as its cause, when a logger does not
  /// answer `LoggerInitialized`. The loggers started before it stay
  /// subscribed, and the saved loggers, the level and the standard out
  /// logger are left as they were.
  pub fn start_default_loggers(&self, loggers: &[ActorRef], level: LogLevel) -> Result<(), ConfigurationException> {
    // The standard out logger named among `loggers` is not started as a
    // logger: it keeps the channels it has and only escapes the unsubscribe
    // below (`event/Logging.scala:135-136・173-175`).
    let stdout = StandardOutLogger::actor_ref();
    let keeps_stdout = loggers.contains(&stdout);
    let loggers: Vec<ActorRef> = loggers.iter().filter(|logger| **logger != stdout).cloned().collect();
    let loggers = loggers.as_slice();
    for logger in loggers {
      if let Err((detail, error)) = self.add_logger(logger, level) {
        execution_host::write_standard_err("error while starting up loggers");
        execution_host::write_standard_err(&detail);
        return Err(error);
      }
    }
    self.finish_start_default_loggers(loggers, level, keeps_stdout);
    Ok(())
  }

  /// Spawns and starts the loggers configured by `loggers_setup` at `level`,
  /// mirroring `LoggingBus.startDefaultLoggers` (`event/Logging.scala:123-185`)
  /// and `addLogger` (`event/Logging.scala:216-243`).
  pub(crate) fn start_configured_loggers(
    &self,
    loggers_setup: &LoggersSetup,
    level: LogLevel,
  ) -> Result<(), ConfigurationException> {
    let default_fallback = [LoggerSpec::default_logger()];
    let configured =
      if loggers_setup.loggers().is_empty() { default_fallback.as_slice() } else { loggers_setup.loggers() };
    let dispatcher = loggers_setup.loggers_dispatcher();
    let keeps_stdout = configured.iter().any(LoggerSpec::is_standard_out_logger);
    let mut started = Vec::new();
    for entry in configured {
      let Some(props) = entry.props() else {
        continue;
      };
      let id = self.setup.with(|setup| {
        setup.next_logger_id += 1;
        setup.next_logger_id
      });
      let name = format!("log{id}-{}", entry.name());
      let actor = match self.system().system_actor_of(props.clone().with_dispatcher(dispatcher), name.as_str()) {
        | Ok(actor) => actor,
        | Err(error) => {
          let detail = error.to_string();
          execution_host::write_standard_err("error while starting up loggers");
          execution_host::write_standard_err(&detail);
          let message = format!("Could not start logger due to [{detail}]");
          let wrapped = match error {
            | ActorCreationError::Configuration(inner) => ConfigurationException::with_source(message, inner),
            | ActorCreationError::InvalidName(inner) => {
              ConfigurationException::with_thrown(message, shared_cause(inner))
            },
            | ActorCreationError::IllegalState(inner) => {
              ConfigurationException::with_thrown(message, shared_cause(inner))
            },
            | ActorCreationError::UnsupportedOperation(inner) => {
              ConfigurationException::with_thrown(message, shared_cause(inner))
            },
          };
          return Err(wrapped);
        },
      };
      if let Err((detail, error)) = self.add_logger(&actor, level) {
        execution_host::write_standard_err("error while starting up loggers");
        execution_host::write_standard_err(&detail);
        return Err(error);
      }
      started.push(actor);
    }
    self.finish_start_default_loggers(&started, level, keeps_stdout);
    Ok(())
  }

  /// Saves `loggers` and `level` under the logging guard, unsubscribes any
  /// previously active loggers omitted from `loggers`, publishes the
  /// `"Default Loggers started"` debug record, and unsubscribes
  /// `StandardOutLogger` unless `keeps_stdout` is set.
  fn finish_start_default_loggers(&self, loggers: &[ActorRef], level: LogLevel, keeps_stdout: bool) {
    let stdout = StandardOutLogger::actor_ref();
    let (reconciled_added, reconciled_removed, debug_notes, replaced) = {
      let _entered = self.logging_guard.enter_as(self.context());
      let (added, mut removed, mut notes) = self.reconcile_loggers(loggers, level);
      let loggers_vec = loggers.to_vec();
      let replaced = self.setup.with(|setup| {
        setup.log_level = Some(level);
        mem::replace(&mut setup.loggers, loggers_vec)
      });
      for stale in &replaced {
        if *stale == stdout || loggers.contains(stale) {
          continue;
        }
        self.unsubscribe_from_all_levels(stale, &mut removed, &mut notes);
      }
      (added, removed, notes, replaced)
    };
    drop(replaced);
    for logger in &reconciled_added {
      self.register_with_unsubscriber(logger);
    }
    for logger in &reconciled_removed {
      self.unregister_if_no_more_subscribed_channels(logger);
    }
    for note in debug_notes {
      self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &note));
    }
    self.publish(Debug::new(self.log_name(), DEBUG_LOG_CLASS, "Default Loggers started"));
    if !keeps_stdout {
      self.unsubscribe_all(Some(stdout));
    }
  }

  /// Subscribes `logger` to `level` and every more severe level and
  /// unsubscribes it from every less severe level.
  fn apply_logger_level(&self, logger: &ActorRef, level: LogLevel) {
    for candidate in LOG_LEVELS {
      if candidate <= level {
        self.subscribe(Some(logger.clone()), candidate.event_class());
      } else {
        self.unsubscribe(Some(logger.clone()), candidate.event_class());
      }
    }
  }

  /// Unsubscribes `stale` from every channel, recording each removal and its
  /// debug note.
  fn unsubscribe_from_all_levels(&self, stale: &ActorRef, removed: &mut Vec<ActorRef>, notes: &mut Vec<String>) {
    for candidate in LOG_LEVELS {
      let class = candidate.event_class();
      if self.bus.unsubscribe(stale, class) {
        removed.push(stale.clone());
        self.note_unsubscribed(notes, stale, class);
      }
    }
  }

  /// Records that `logger` subscribed to `class` when debugging is on.
  fn note_subscribed(&self, notes: &mut Vec<String>, logger: &ActorRef, class: EventClass) {
    if self.debug {
      notes.push(format!("subscribing {} to channel {}", logger.path(), class));
    }
  }

  /// Records that `logger` unsubscribed from `class` when debugging is on.
  fn note_unsubscribed(&self, notes: &mut Vec<String>, logger: &ActorRef, class: EventClass) {
    if self.debug {
      notes.push(format!("unsubscribing {} from channel {}", logger.path(), class));
    }
  }

  /// Reconciles every logger's bus subscriptions to `level` without running
  /// synchronous callbacks before the saved logger list and level are updated.
  fn reconcile_loggers(&self, loggers: &[ActorRef], level: LogLevel) -> (Vec<ActorRef>, Vec<ActorRef>, Vec<String>) {
    let mut added = Vec::new();
    let mut removed = Vec::new();
    let mut notes = Vec::new();
    for logger in loggers {
      self.reconcile_logger_levels(logger, level, &mut added, &mut removed, &mut notes);
    }
    (added, removed, notes)
  }

  /// Subscribes `logger` to `level` and unsubscribes it from every other
  /// level, appending each subscription change and its debug note.
  fn reconcile_logger_levels(
    &self,
    logger: &ActorRef,
    level: LogLevel,
    added: &mut Vec<ActorRef>,
    removed: &mut Vec<ActorRef>,
    notes: &mut Vec<String>,
  ) {
    for candidate in LOG_LEVELS {
      let class = candidate.event_class();
      if candidate <= level {
        if self.bus.subscribe(Some(logger.clone()), class) {
          added.push(logger.clone());
          self.note_subscribed(notes, logger, class);
        }
      } else if self.bus.unsubscribe(logger, class) {
        removed.push(logger.clone());
        self.note_unsubscribed(notes, logger, class);
      }
    }
  }

  /// Asks `logger` to initialize and subscribes it to `level` and every more
  /// severe level, as Pekko's `addLogger` does (`event/Logging.scala:216-243`).
  fn add_logger(&self, logger: &ActorRef, level: LogLevel) -> Result<(), (String, ConfigurationException)> {
    let timeout = self.setup.with(|setup| setup.logger_startup_timeout);
    let path = logger.path();
    let name = path.name();
    let asked = self.ask_logger(logger, timeout);
    let reply = match &asked {
      | Ok(response) if response.is::<LoggerInitialized>() => LoggerInitReply::LoggerInitialized,
      | Ok(_) => LoggerInitReply::Unexpected,
      | Err(None) => LoggerInitReply::TimedOut,
      | Err(Some(_)) => LoggerInitReply::AskFailed,
    };
    match LoggerInitVerdict::decide(reply) {
      | LoggerInitVerdict::Start => {},
      | LoggerInitVerdict::FailWithWarning => {
        let text = format!(
          "Logger {name} did not respond within Timeout({}) to InitializeLogger(bus)",
          finite_duration(timeout)
        );
        self.publish(Warning::new(self.log_name(), DEBUG_LOG_CLASS, &text));
        return Err(logger_init_failure(name, "[TIMEOUT]"));
      },
      | LoggerInitVerdict::FailUnexpected => {
        let sent = match asked {
          | Ok(response) => response.display_text(),
          | Err(_) => String::from("[TIMEOUT]"),
        };
        return Err(logger_init_failure(name, &sent));
      },
      | LoggerInitVerdict::FailAsk => {
        let failure = match asked {
          | Err(Some(failure)) => failure,
          | _ => String::from("[TIMEOUT]"),
        };
        let error = ConfigurationException::new(format!("Could not start logger due to [{failure}]"));
        return Err((failure, error));
      },
    }
    self.apply_logger_level(logger, level);
    self.publish(Debug::new(self.log_name(), DEBUG_LOG_CLASS, &format!("logger {name} started")));
    Ok(())
  }

  /// Drives the system one step at a time until `done` holds, the system is
  /// idle, or `timeout` elapses on the host's wait clock since `started`.
  /// Returns the time still left before `timeout`.
  fn drive_until(&self, started: Option<Duration>, timeout: Duration, done: impl Fn() -> bool) -> Duration {
    while !done() {
      if let (Some(start), Some(now)) = (started, execution_host::wait_time()) {
        if now.saturating_sub(start) >= timeout {
          return Duration::ZERO;
        }
      }
      if !self.system().run_one() {
        break;
      }
    }
    match (started, execution_host::wait_time()) {
      | (Some(start), Some(now)) => timeout.saturating_sub(now.saturating_sub(start)),
      | _ => timeout,
    }
  }

  /// Asks `logger` with `InitializeLogger` and waits up to `timeout` for the
  /// answer, as `actor ? InitializeLogger(this)` with `Await.result` does.
  /// The system is driven one step at a time until the ask completes, the
  /// system is idle, or `timeout` elapses, so a logger the calling context
  /// runs answers without a wait driver and a busy actor cannot starve the
  /// deadline. Returns `Err(None)` when no answer came in time and
  /// `Err(Some(_))` with the text of the failure the ask completed with.
  #[cfg(feature = "blocking-api")]
  fn ask_logger(&self, logger: &ActorRef, timeout: Duration) -> Result<Message, Option<String>> {
    let Some(started) = execution_host::wait_time() else {
      return self.ask_logger_without_blocking(logger, timeout);
    };
    let limit = WaitDeadline::At(started.saturating_add(timeout));
    let ask = logger.ask_with_timeout(InitializeLogger::new(self.bus.clone()), Timeout::new(timeout));
    let _remaining = self.drive_until(Some(started), timeout, || ask.is_completed());
    match ask.try_await_until(limit) {
      | Ok(response) => Ok(response),
      | Err(AskError::WaitTimedOut | AskError::AskTimedOut(_)) => Err(None),
      | Err(AskError::Failed(cause)) => Err(Some(cause.to_string())),
    }
  }

  /// Without a blocking wait (or on a host without a wait clock), sends
  /// `InitializeLogger` from a temporary reply address below `/temp` that
  /// keeps the answer (unwrapping one level of [`Status`] as `ask` does, and
  /// rejecting replies received at or after `timeout` when the host has a
  /// wait clock), drives the system one step at a time until the answer
  /// arrives, the system is idle, or `timeout` elapses, and takes no answer
  /// by then as the timeout.
  #[cfg(not(feature = "blocking-api"))]
  fn ask_logger(&self, logger: &ActorRef, timeout: Duration) -> Result<Message, Option<String>> {
    self.ask_logger_without_blocking(logger, timeout)
  }

  fn ask_logger_without_blocking(&self, logger: &ActorRef, timeout: Duration) -> Result<Message, Option<String>> {
    let started = execution_host::wait_time();
    let answer = Arc::new(LockCell::new(SpinLockFactory.new_lock(), "EventStream::logger_answer", None));
    let slot = Arc::clone(&answer);
    let name = format!("${}", next_actor_id());
    let path = ActorPath::from_root(logger.path().root().clone()).with_child("temp").with_child(&name);
    // The first answer received before the deadline completes the ask, as the
    // promise of Pekko's ask does; a later one is handed back and dropped
    // outside the lock.
    let keep = move |_: &ActorRef, message: Message| {
      if let (Some(start), Some(now)) = (started, execution_host::wait_time()) {
        if now.saturating_sub(start) >= timeout {
          return;
        }
      }
      let decoded = match message.downcast_ref::<Status>() {
        | Some(status) => match (status.value(), status.cause()) {
          | (Some(inner), _) => Ok(inner.clone()),
          | (_, Some(cause)) => Err(cause.to_string()),
          | (None, None) => Ok(message),
        },
        | None => Ok(message),
      };
      let late = slot.with(|answer: &mut Option<Result<Message, String>>| match answer {
        | Some(_) => Some(decoded),
        | None => answer.replace(decoded),
      });
      drop(late);
    };
    let boundary = FunctionBoundary::new(Arc::from(Box::new(keep) as Box<dyn Fn(&ActorRef, Message) + Send + Sync>));
    let asker = next_actor_ref(path, Arc::from(Box::new(boundary) as Box<dyn ShardBoundary>));
    logger.tell(InitializeLogger::new(self.bus.clone()), asker);
    let _remaining = self.drive_until(started, timeout, || answer.with(|slot| slot.is_some()));
    match answer.with(Option::take) {
      | Some(Ok(response)) => Ok(response),
      | Some(Err(cause)) => Err(Some(cause)),
      | None => Err(None),
    }
  }

  /// Returns the log source of what the stream logs while it starts its
  /// loggers: `simpleName(this) + "(" + system + ")"`
  /// (`event/Logging.scala:124`).
  fn log_name(&self) -> String {
    format!("{LOG_SOURCE}({})", AddressDisplay::new(self.system().dead_letters().path().root().address()))
  }

  /// Sets how long [`EventStream::start_default_loggers`] waits for each
  /// logger to answer (`pekko.logger-startup-timeout`).
  pub(crate) fn set_logger_startup_timeout(&self, timeout: Duration) {
    self.setup.with(|setup| setup.logger_startup_timeout = timeout);
  }

  /// Subscribes the standard out logger to the levels `level` accepts and
  /// makes it the stream's logger at that level, before any default logger
  /// starts.
  ///
  /// Mirrors `LoggingBus.startStdoutLogger` (`event/Logging.scala:92-118`),
  /// which `ActorSystemImpl` calls as soon as it has made its event stream
  /// (`ActorSystem.scala:985`), so what the system logs while it starts,
  /// such as the scheduler's tick warning, is printed. `level` is
  /// `pekko.stdout-loglevel`.
  pub(crate) fn start_stdout_logger(&self, level: LogLevel) {
    self.set_up_stdout_logger(level);
    self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, "StandardOutLogger started"));
  }

  /// Mirrors `LoggingBus.setUpStdoutLogger` (`event/Logging.scala:92-110`).
  fn set_up_stdout_logger(&self, level: LogLevel) {
    let stdout = StandardOutLogger::actor_ref();
    for candidate in LOG_LEVELS {
      if candidate <= level {
        self.subscribe(Some(stdout.clone()), candidate.event_class());
      }
    }
    let _entered = self.logging_guard.enter_as(self.context());
    self.setup.with(|setup| {
      setup.stdout_log_level = level;
      setup.loggers.push(stdout);
      setup.log_level = Some(level);
    });
  }

  /// Stops the default loggers the way `LoggingBus.stopDefaultLoggers` does
  /// (`event/Logging.scala:183-205`): unless the standard out logger is
  /// among them, it is set up again at `pekko.stdout-loglevel` first, so
  /// what the system logs while it shuts down is printed; then every other
  /// logger is unsubscribed from each channel.
  ///
  /// Returns the loggers for the caller to stop, the standard out logger
  /// excepted, since stopping one needs the executor that the caller already
  /// holds. The system stops its loggers only when it terminates, so this
  /// also lets go of the system's logging filter; an actor log bound later
  /// asks a [`DefaultLoggingFilter`].
  pub(crate) fn stop_default_loggers(&self) -> Vec<ActorRef> {
    let stdout = StandardOutLogger::actor_ref();
    let (loggers, filter, stdout_level) =
      self.setup.with(|setup| (mem::take(&mut setup.loggers), setup.logging_filter.take(), setup.stdout_log_level));
    // A filter the system's setup built may keep this stream, whose setup
    // keeps the filter; letting it go here breaks that cycle. It drops outside
    // the lock, since its `Drop` may reach the stream.
    drop(filter);
    if loggers.contains(&stdout) {
      let kept = stdout.clone();
      self.setup.with(|setup| setup.loggers.push(kept));
    } else {
      self.set_up_stdout_logger(stdout_level);
      self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, "shutting down: StandardOutLogger"));
    }
    let loggers: Vec<ActorRef> = loggers.into_iter().filter(|logger| *logger != stdout).collect();
    for logger in &loggers {
      self.unsubscribe_all(Some(logger.clone()));
    }
    self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, "all default loggers stopped"));
    loggers
  }

  /// Changes the level that the default loggers listen to.
  ///
  /// Mirrors `LoggingBus.setLogLevel`: a level the loggers did not listen to
  /// before and that the new setting accepts is subscribed, and a level they
  /// listened to and the new setting drops is unsubscribed. `Error < Warning <
  /// Info < Debug`, so a higher setting also accepts the less severe levels.
  ///
  /// The whole change runs under the logging guard, as Pekko's runs under `guard`: calls
  /// from other contexts wait for it, so the saved level always names the subscriptions the
  /// last finished call made. A call from further in on the same call stack, such as a
  /// function reference that a subscription's debug event reaches, enters the guard again if
  /// the host or the boundary names its context. Without a name it waits for itself and never
  /// returns. A call that must wait panics instead if its host cannot block it.
  pub fn set_log_level(&self, level: LogLevel) {
    let _entered = self.logging_guard.enter_as(self.context());
    let (previous, loggers) = self.logging_setup();
    for (candidate, subscribe) in level_changes(previous, level) {
      self.change_logger_subscriptions(&loggers, candidate, subscribe);
    }
    self.setup.with(|setup| setup.log_level = Some(level));
  }

  /// The saved level and the default loggers, read under one lock.
  fn logging_setup(&self) -> (Option<LogLevel>, Vec<ActorRef>) {
    self.setup.with(|setup| (setup.log_level, setup.loggers.clone()))
  }

  /// Subscribes each of `loggers` to the channel of `level`, or unsubscribes
  /// it when `subscribe` is `false`.
  fn change_logger_subscriptions(&self, loggers: &[ActorRef], level: LogLevel, subscribe: bool) {
    let class = level.event_class();
    for logger in loggers {
      if subscribe {
        self.subscribe(Some(logger.clone()), class);
      } else {
        self.unsubscribe(Some(logger.clone()), class);
      }
    }
  }

  /// Names the caller's execution context for the logging guard: the one
  /// the execution host names, or else the one the boundary names.
  pub(crate) fn context(&self) -> Option<usize> {
    execution_host::context_id().or_else(|| self.boundary.as_ref().and_then(|boundary| boundary.reentry_context_id()))
  }

  /// Returns the current log level of the default loggers, if set.
  pub(crate) fn log_level(&self) -> Option<LogLevel> {
    self.setup.with(|setup| setup.log_level)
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

  fn register_with_unsubscriber(&self, subscriber: &ActorRef) {
    let unsubscriber = self.setup.with(|setup| setup.unsubscriber.clone());
    let Some(unsubscriber) = unsubscriber else {
      return;
    };
    self.notify_unsubscriber(unsubscriber, subscriber, true);
  }

  fn unregister_if_no_more_subscribed_channels(&self, subscriber: &ActorRef) {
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
  let unsubscribing = format!("unsubscribing {} from all channels", subscriber.path());
  bus.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &unsubscribing));
}

/// The pieces the stream starts on request, besides its subscribers.
struct StreamSetup {
  unsubscriber: Option<ActorRef>,
  loggers: Vec<ActorRef>,
  log_level: Option<LogLevel>,
  stdout_log_level: LogLevel,
  logger_startup_timeout: Duration,
  next_logger_id: usize,
  forwarder_started: bool,
  logging_filter: Option<Arc<dyn LoggingFilter>>,
}

impl StreamSetup {
  fn new() -> Self {
    Self {
      unsubscriber: None,
      loggers: Vec::new(),
      log_level: None,
      stdout_log_level: LoggingSettings::defaults().stdout_log_level(),
      logger_startup_timeout: LoggingSettings::defaults().logger_startup_timeout(),
      next_logger_id: 0,
      forwarder_started: false,
      logging_filter: None,
    }
  }
}

/// The levels of a log event, from the most severe to the least.
const LOG_LEVELS: [LogLevel; 4] = [LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug];

/// The subscriptions that moving the loggers from `previous` to `level`
/// changes, in the order `LoggingBus.setLogLevel` makes them: first every
/// level to subscribe (`true`), then every level to unsubscribe (`false`).
fn level_changes(previous: Option<LogLevel>, level: LogLevel) -> Vec<(LogLevel, bool)> {
  let added = LOG_LEVELS
    .into_iter()
    .filter(|candidate| previous.is_none_or(|old| *candidate > old) && *candidate <= level)
    .map(|candidate| (candidate, true));
  let dropped = LOG_LEVELS
    .into_iter()
    .filter(|candidate| previous.is_some_and(|old| *candidate <= old) && *candidate > level)
    .map(|candidate| (candidate, false));
  added.chain(dropped).collect()
}

/// Writes `duration` as Scala's `FiniteDuration.toString` writes the
/// millisecond durations `Settings` reads (`ActorSystem.scala:438`).
fn finite_duration(duration: Duration) -> String {
  match duration.as_millis() {
    | 1 => String::from("1 millisecond"),
    | millis => format!("{millis} milliseconds"),
  }
}

/// Builds the stderr detail line and `ConfigurationException` wrapping a
/// `LoggerInitializationException` when `name` did not answer
/// `LoggerInitialized` (`event/Logging.scala:183-185, 236-238`).
fn logger_init_failure(name: &str, sent: &str) -> (String, ConfigurationException) {
  let failure = LoggerInitializationException::new(format!(
    "Logger {name} did not respond with LoggerInitialized, sent instead {sent}"
  ));
  let detail = format!("{}: {failure}", LoggerInitializationException::PEKKO_CLASS_NAME);
  let message = format!("Could not start logger due to [{detail}]");
  (detail, ConfigurationException::with_thrown(message, shared_cause(failure)))
}

fn shared_cause<T: Any + Send + Sync>(value: T) -> ErrorCause {
  ErrorCause::Shared(Arc::from(Box::new(value) as Box<dyn Any + Send + Sync>))
}
