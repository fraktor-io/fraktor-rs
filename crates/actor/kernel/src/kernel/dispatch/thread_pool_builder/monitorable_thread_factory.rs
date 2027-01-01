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

//! The factory that names and counts the threads of an actor system.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::vec;
use core::mem;

use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::thread::{NewThread, NoThread, ThreadFactory, ThreadNumbers, ThreadSpawner};
use fraktor_actor_port::PanicPayload;
use portable_atomic::AtomicU8;

use super::system_thread_numbers::SystemThreadNumbers;
use crate::kernel::actor::error::UnsupportedOperationError;
use crate::kernel::actor::logging::filter::LoggingFilter;
use crate::kernel::actor::logging::LogPublisher;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::event::{EventStreamBus, EventStreamBusWeak};
use crate::kernel::execution_host::{catch_unwind, describe_panic_payload};
use crate::kernel::sync::{arc_dyn, Arc, LockCell, SpinLockFactory, Weak};

#[cfg(test)]
#[path = "monitorable_thread_factory_test.rs"]
mod tests;

/// Makes the log handles of a managed thread weak once its owner closes, so a
/// thread that sleeps or is stuck cannot retain the event stream or its logging
/// filter past system drop.
pub(crate) type UncaughtLogRelease = Box<dyn FnOnce() + Send + Sync>;

/// The event-stream handles needed to report an uncaught thread failure even
/// after the system and its event stream handles have been dropped.
#[derive(Clone)]
struct UncaughtLog {
  _bus: EventStreamBus,
  _log_level: Arc<AtomicU8>,
  log: LogPublisher,
}

impl UncaughtLog {
  fn downgrade(&self) -> WeakUncaughtLog {
    let (log, filter) = self.log.clone().split_filter();
    WeakUncaughtLog {
      bus: self._bus.downgrade(),
      log_level: Arc::downgrade(&self._log_level),
      filter: filter.as_ref().map(Arc::downgrade),
      log,
    }
  }
}

/// The handles of an [`UncaughtLog`] without a hold on the system.
///
/// The factory of the system keeps the strong ones as long as the system exists
/// (`ActorSystem.scala:875-880, 926-927`), so until then they can be had back.
#[derive(Clone)]
struct WeakUncaughtLog {
  bus: EventStreamBusWeak,
  log_level: Weak<AtomicU8>,
  filter: Option<Weak<dyn LoggingFilter>>,
  /// Without its filter.
  log: LogPublisher,
}

impl WeakUncaughtLog {
  /// Returns the log, or `None` once the system is gone.
  fn upgrade(self) -> Option<UncaughtLog> {
    let bus = self.bus.upgrade()?;
    let log_level = self.log_level.upgrade()?;
    let log = match self.filter {
      | Some(filter) => self.log.asking(filter.upgrade()?),
      | None => self.log,
    };
    Some(UncaughtLog { _bus: bus, _log_level: log_level, log })
  }
}

impl WeakUncaughtLog {
  /// Logs what ended a thread that the system did not start itself, a thread of a
  /// pool. The pool belongs to the system, so the thread does not keep the log.
  ///
  /// Returns what the thread has to drop, which is a failure that is no text, and what a
  /// log that panics leaves behind.
  fn report(&self, thread_name: &str, payload: PanicPayload) -> Option<PanicPayload> {
    let (cause_type, message) = describe_panic_payload(payload.as_ref());
    let is_text = message.is_some();
    let cause = ErrorCause::from_payload(payload);
    let logged = self.clone().upgrade().map_or(Ok(()), |uncaught| {
      catch_unwind(|| uncaught.log.error_with_captured(cause_type, message, Some(&cause), &uncaught_text(thread_name)))
    });
    let cause = (!is_text).then(|| Box::new(cause) as PanicPayload);
    let thrown = logged.err().filter(|thrown| describe_panic_payload(thrown.as_ref()).1.is_none());
    match (cause, thrown) {
      | (Some(cause), Some(thrown)) => Some(Box::new(DropOneByOne(vec![cause, thrown]))),
      | (cause, thrown) => cause.or(thrown),
    }
  }
}

/// The message of `ActorSystemImpl.uncaughtExceptionHandler` (`ActorSystem.scala:880`).
fn uncaught_text(thread_name: &str) -> String {
  format!("Uncaught error from thread [{thread_name}]")
}

/// The log of a managed thread, before and after its owner closes.
#[derive(Clone)]
enum ManagedLog {
  Held(UncaughtLog),
  Released(WeakUncaughtLog),
}

/// How a [`ThreadFailureHandler`] holds its [`UncaughtLog`].
#[derive(Clone)]
enum UncaughtLogHandle {
  /// Owned directly by the thread, for user threads that may outlive the
  /// system.
  Retained(UncaughtLog),
  /// Held behind a shared slot whose handles become weak when a managed system
  /// thread (such as the default scheduler) closes.
  Detachable(Arc<LockCell<ManagedLog>>),
}

impl UncaughtLogHandle {
  /// Returns the log to write to. What it upgrades or drops, it does outside the
  /// lock, since the last handle of a filter may go here.
  fn get(&self) -> Option<UncaughtLog> {
    match self {
      | Self::Retained(log) => Some(log.clone()),
      | Self::Detachable(slot) => match slot.with(|log| log.clone()) {
        | ManagedLog::Held(log) => Some(log),
        | ManagedLog::Released(log) => log.upgrade(),
      },
    }
  }
}

/// Catches an unwinding failure of a thread's task and logs it to the system's
/// log, mirroring `ActorSystemImpl.uncaughtExceptionHandler`
/// (`ActorSystem.scala:875-880`).
///
/// Keeps strong handles to the event stream's subscription table and log-level
/// slot so that a thread whose task fails after the system and its event
/// stream handles are dropped still passes the default logging filter and
/// delivers its log event to surviving subscribers.
#[derive(Clone)]
struct ThreadFailureHandler {
  catcher: Arc<dyn FailureCatcher>,
  log: UncaughtLogHandle,
}

impl ThreadFailureHandler {
  fn run(&self, thread_name: &str, task: Box<dyn FnOnce() + Send>) {
    let mut task = Some(task);
    let outcome = self.catcher.run(&mut || {
      if let Some(task) = task.take() {
        task();
      }
    });
    if let RunOutcome::Failed { message, cause_type, payload } = outcome {
      let mut payload = DropOneByOne(payload);
      if let Some(uncaught_log) = self.log.get() {
        uncaught_log.log.error_with_failure(cause_type, message, payload.take(), &uncaught_text(thread_name));
      }
    }
  }
}

/// Makes threads that are called `<name>-<number>`, counting from 1.
///
/// Mirrors Pekko's `MonitorableThreadFactory`
/// (`ThreadPoolBuilder.scala:235-261`). The factory of an actor system has the
/// name of the system. A copy [with another name](Self::with_name) shares the
/// counter and the uncaught failure handler, so all threads of a system are
/// numbered in one row and report uncaught failures to the system's log.
///
/// A thread takes its number when it is made. One that the platform refuses, or
/// that nobody starts, keeps its number, and the next thread gets the one after
/// it. On a platform without threads every start is refused.
#[derive(Clone)]
pub struct MonitorableThreadFactory {
  name: String,
  /// Starts the threads. `None` on a platform without threads.
  threads: Option<Arc<dyn ThreadSpawner>>,
  counter: SystemThreadNumbers,
  /// Logs an uncaught failure of a thread's task when the platform can catch
  /// panics.
  uncaught: Option<ThreadFailureHandler>,
}

impl MonitorableThreadFactory {
  /// Creates a factory called `name` with a counter of its own.
  pub(crate) fn new(name: &str, threads: Option<Arc<dyn ThreadSpawner>>) -> Self {
    Self { name: String::from(name), threads, counter: SystemThreadNumbers::new(), uncaught: None }
  }

  /// Attaches the system's uncaught failure handler to the factory, to every
  /// copy later made with [`Self::with_name`], and to the [counter](Self::numbers)
  /// for the pools of the system.
  pub(crate) fn with_uncaught_handler(
    mut self,
    catcher: Arc<dyn FailureCatcher>,
    bus: EventStreamBus,
    log_level: Arc<AtomicU8>,
    log: LogPublisher,
  ) -> Self {
    let uncaught_log = UncaughtLog { _bus: bus, _log_level: log_level, log };
    let for_pools = uncaught_log.downgrade();
    self.counter = self.counter.reporting_to(arc_dyn(
      move |thread_name: &str, payload: PanicPayload| for_pools.report(thread_name, payload),
      |report| report,
    ));
    self.uncaught = Some(ThreadFailureHandler { catcher, log: UncaughtLogHandle::Retained(uncaught_log) });
    self
  }

  /// Returns a copy named `name` sharing the counter, and what makes its log
  /// handles weak when the managed thread's owner closes. A failure after that is
  /// logged as long as the system exists.
  pub(crate) fn for_managed_thread(&self, name: &str) -> (Self, Option<UncaughtLogRelease>) {
    let mut copy = self.with_name(name);
    let Some(handler) = copy.uncaught.as_mut() else {
      return (copy, None);
    };
    let Some(uncaught_log) = handler.log.get() else {
      return (copy, None);
    };
    let released = uncaught_log.downgrade();
    let slot = Arc::new(LockCell::new(
      SpinLockFactory.new_lock(),
      "MonitorableThreadFactory::uncaught_log",
      ManagedLog::Held(uncaught_log),
    ));
    handler.log = UncaughtLogHandle::Detachable(Arc::clone(&slot));
    let release: UncaughtLogRelease = Box::new(move || {
      let held = slot.with(|log| mem::replace(log, ManagedLog::Released(released)));
      drop(held);
    });
    (copy, Some(release))
  }

  /// Returns the name of the factory, with which the names of its threads begin.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns a copy of the factory that is called `name` and shares the counter.
  #[must_use]
  pub fn with_name(&self, name: &str) -> Self {
    Self { name: String::from(name), ..self.clone() }
  }

  /// Returns the counter, for the executors of the system.
  pub(crate) fn numbers(&self) -> &SystemThreadNumbers {
    &self.counter
  }

  /// Returns whether the platform has threads.
  pub(crate) fn has_threads(&self) -> bool {
    self.threads.is_some()
  }
}

impl ThreadFactory for MonitorableThreadFactory {
  fn new_thread(&self, task: Box<dyn FnOnce() + Send>) -> NewThread {
    let number = self.counter.next_number();
    let threads = self.threads.clone();
    let uncaught = self.uncaught.clone();
    NewThread::new(format!("{}-{number}", self.name), move |name| match threads {
      | Some(threads) => {
        let task: Box<dyn FnOnce() + Send> = match uncaught {
          | Some(uncaught) => {
            let thread_name = String::from(name);
            Box::new(move || uncaught.run(&thread_name, task))
          },
          | None => task,
        };
        threads.spawn(name, task)
      },
      | None => {
        let cause = UnsupportedOperationError::new(String::from("the platform has no threads"));
        Err(NoThread::new(Box::new(cause)))
      },
    })
  }
}
