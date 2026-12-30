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

//! Default-logger and log-level lifecycle on [`EventStream`], mirroring
//! `org.apache.pekko.event.LoggingBus`.

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{any::Any, mem, time::Duration};
use portable_atomic::Ordering;

use fraktor_actor_domain::event::{LoggerInitReply, LoggerInitVerdict};
use fraktor_actor_port::sync::LockFactory;

use super::event_stream::{decode_log_level, encode_log_level, EventStream, DEBUG_LOG_CLASS, LOG_SOURCE};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_id, next_actor_ref};
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::WaitDeadline;
use crate::kernel::actor::address::AddressDisplay;
use crate::kernel::actor::Status;
use crate::kernel::executor::FunctionBoundary;
#[cfg(feature = "blocking-api")]
use crate::kernel::pattern::AskError;
#[cfg(feature = "blocking-api")]
use crate::kernel::timing::timeout::Timeout;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    error::{ActorCreationError, ConfigurationError},
    logging::{
      std_out::StandardOutLogger, Debug, InitializeLogger, LogLevel, LoggerInitializationError, LoggerInitialized,
      LoggerSpec, LoggersSetup, Warning,
    },
    supervision::ErrorCause,
  },
  event::{EventClass, EventLogLevel},
  execution_host,
  executor::ShardBoundary,
  message::Message,
  sync::{Arc, LockCell, SpinLockFactory},
};

impl EventStream {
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
  /// [`LoggingSettings::logger_startup_timeout`](crate::kernel::actor::actor_system::configuration::LoggingSettings::logger_startup_timeout)
  /// for the answer, publishes the Warning Pekko publishes when none comes,
  /// and stops at the first logger that does not answer [`LoggerInitialized`].
  /// A build without the `blocking-api` feature cannot wait: it drives the
  /// system until it is idle and takes no answer by then as the timeout.
  ///
  /// # Errors
  ///
  /// Returns the [`ConfigurationError`] Pekko's `startDefaultLoggers`
  /// throws (`event/Logging.scala:179-184`), with the
  /// [`LoggerInitializationError`] as its cause, when a logger does not
  /// answer `LoggerInitialized`. The loggers started before it stay
  /// subscribed, and the saved loggers, the level and the standard out
  /// logger are left as they were.
  pub fn start_default_loggers(&self, loggers: &[ActorRef], level: LogLevel) -> Result<(), ConfigurationError> {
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
  ) -> Result<(), ConfigurationError> {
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
            | ActorCreationError::Configuration(inner) => ConfigurationError::with_source(message, inner),
            | ActorCreationError::InvalidName(inner) => ConfigurationError::with_thrown(message, shared_cause(inner)),
            | ActorCreationError::Spawn(inner) => ConfigurationError::with_thrown(message, shared_cause(inner)),
            | ActorCreationError::UnsupportedOperation(inner) => {
              ConfigurationError::with_thrown(message, shared_cause(inner))
            },
            | ActorCreationError::RejectedExecution(inner) => {
              ConfigurationError::with_thrown(message, shared_cause(inner))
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
  /// previously active loggers omitted from `loggers`, starts the forwarder of
  /// unhandled messages when `pekko.actor.debug.unhandled` is on, publishes the
  /// `"Default Loggers started"` debug record, and unsubscribes
  /// `StandardOutLogger` unless `keeps_stdout` is set
  /// (`event/Logging.scala:157-181`).
  fn finish_start_default_loggers(&self, loggers: &[ActorRef], level: LogLevel, keeps_stdout: bool) {
    let stdout = StandardOutLogger::actor_ref();
    let (reconciled_added, reconciled_removed, debug_notes, replaced) = {
      let _entered = self.logging_guard.enter_as(self.context());
      let (added, mut removed, mut notes) = self.reconcile_loggers(loggers, level);
      let loggers_vec = loggers.to_vec();
      let replaced = self.setup.with(|setup| {
        self.store_log_level(level);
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
    if self.system().debug_settings().unhandled() {
      self.start_unhandled_message_forwarder();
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
      if LogLevel::from(candidate) <= level {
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
      notes.push(format!("subscribing {logger} to channel {class}"));
    }
  }

  /// Records that `logger` unsubscribed from `class` when debugging is on.
  fn note_unsubscribed(&self, notes: &mut Vec<String>, logger: &ActorRef, class: EventClass) {
    if self.debug {
      notes.push(format!("unsubscribing {logger} from channel {class}"));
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
      if LogLevel::from(candidate) <= level {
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
  fn add_logger(&self, logger: &ActorRef, level: LogLevel) -> Result<(), (String, ConfigurationError)> {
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
        let error = ConfigurationError::new(format!("Could not start logger due to [{failure}]"));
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
      if !self.system().step_while_waiting() {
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
    if self.system().monotonic_clock().is_none() {
      return self.ask_logger_without_blocking(logger, timeout);
    }
    let limit = WaitDeadline::At(started.saturating_add(timeout));
    let ask = logger.ask_with_timeout(InitializeLogger::new(self.bus.clone()), Timeout::new(timeout));
    let system = self.system();
    let _completed = limit.drive(|| system.step_while_waiting(), || ask.is_completed());
    if limit.passed() {
      return Err(None);
    }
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
      if LogLevel::from(candidate) <= level {
        self.subscribe(Some(stdout.clone()), candidate.event_class());
      }
    }
    let _entered = self.logging_guard.enter_as(self.context());
    self.setup.with(|setup| {
      setup.stdout_log_level = level;
      setup.loggers.push(stdout);
      self.store_log_level(level);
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
  /// asks a [`DefaultLoggingFilter`](crate::kernel::actor::logging::filter::DefaultLoggingFilter).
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
    self.store_log_level(level);
  }

  pub(super) fn store_log_level(&self, level: LogLevel) {
    self.log_level.store(encode_log_level(Some(level)), Ordering::Release);
  }

  /// The saved level and the default loggers, read under one lock.
  pub(super) fn logging_setup(&self) -> (Option<LogLevel>, Vec<ActorRef>) {
    self.setup.with(|setup| (decode_log_level(self.log_level.load(Ordering::Acquire)), setup.loggers.clone()))
  }

  /// Subscribes each of `loggers` to the channel of `level`, or unsubscribes
  /// it when `subscribe` is `false`.
  pub(super) fn change_logger_subscriptions(&self, loggers: &[ActorRef], level: EventLogLevel, subscribe: bool) {
    let class = level.event_class();
    for logger in loggers {
      if subscribe {
        self.subscribe(Some(logger.clone()), class);
      } else {
        self.unsubscribe(Some(logger.clone()), class);
      }
    }
  }

  /// Returns the current log level of the default loggers, if set.
  pub(crate) fn log_level(&self) -> Option<LogLevel> {
    decode_log_level(self.log_level.load(Ordering::Acquire))
  }
}

/// The levels of a log event, from the most severe to the least.
const LOG_LEVELS: [EventLogLevel; 4] =
  [EventLogLevel::Error, EventLogLevel::Warning, EventLogLevel::Info, EventLogLevel::Debug];

/// The subscriptions that moving the loggers from `previous` to `level`
/// changes, in the order `LoggingBus.setLogLevel` makes them: first every
/// level to subscribe (`true`), then every level to unsubscribe (`false`).
pub(super) fn level_changes(previous: Option<LogLevel>, level: LogLevel) -> Vec<(EventLogLevel, bool)> {
  let added = LOG_LEVELS
    .into_iter()
    .filter(|candidate| {
      let candidate = LogLevel::from(*candidate);
      previous.is_none_or(|old| candidate > old) && candidate <= level
    })
    .map(|candidate| (candidate, true));
  let dropped = LOG_LEVELS
    .into_iter()
    .filter(|candidate| {
      let candidate = LogLevel::from(*candidate);
      previous.is_some_and(|old| candidate <= old) && candidate > level
    })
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

/// Builds the stderr detail line and `ConfigurationError` wrapping a
/// `LoggerInitializationError` when `name` did not answer
/// `LoggerInitialized` (`event/Logging.scala:183-185, 236-238`).
fn logger_init_failure(name: &str, sent: &str) -> (String, ConfigurationError) {
  let failure = LoggerInitializationError::new(format!(
    "Logger {name} did not respond with LoggerInitialized, sent instead {sent}"
  ));
  let detail = format!("{}: {failure}", LoggerInitializationError::PEKKO_CLASS_NAME);
  let message = format!("Could not start logger due to [{detail}]");
  (detail, ConfigurationError::with_thrown(message, shared_cause(failure)))
}

fn shared_cause<T: Any + Send + Sync>(value: T) -> ErrorCause {
  ErrorCause::Shared(Arc::from(Box::new(value) as Box<dyn Any + Send + Sync>))
}
