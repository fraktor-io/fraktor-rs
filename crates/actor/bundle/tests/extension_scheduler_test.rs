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

//! An extension uses the scheduler of its system when that one ticks at least as often
//! as it needs, and a dedicated one otherwise. It closes only what it owns
//! (`cluster/Cluster.scala:168-205`). Pekko has no test for this.

use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::filter::LoggingFilter;
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Error, LogClass, LogEvent, LogLevel, LogPublisher};
use fraktor_actor_kernel::kernel::actor::scheduler::extension::ExtensionScheduler;
use fraktor_actor_kernel::kernel::actor::scheduler::{
  AlreadyCancelled, Cancellable, FnSchedulerTask, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask,
  TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const SUFFIX: &str = "cluster-scheduler";
/// The tick that the extension asks for.
const TICK: Duration = Duration::from_millis(20);
const COARSE_TICK: Duration = Duration::from_millis(200);
const LIMIT: Duration = Duration::from_secs(5);

fn system(name: &str, setup: ActorSystemSetup) -> ActorSystem {
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn ticking_every(tick: Duration) -> ActorSystemSetup {
  ActorSystemSetup::empty().with_setup(SchedulerSettings::new(tick))
}

fn extension_of(system: &ActorSystem) -> ExtensionScheduler {
  let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(64);
  let log = LogPublisher::new(&system.event_stream(), "extension", LogClass::new(0));
  system.downgrade().start_extension_scheduler(settings, SUFFIX, log).expect("the platform starts a thread")
}

fn inline() -> Arc<dyn TaskExecutor> {
  Arc::new(InlineTaskExecutor::new())
}

/// A task that sends the name of the thread it runs on.
fn naming_task() -> (Arc<dyn SchedulerTask>, Receiver<String>) {
  let (sender, receiver) = channel();
  let sender = Mutex::new(sender);
  let task = FnSchedulerTask::new(move || {
    let name = thread::current().name().unwrap_or_default().to_owned();
    sender.lock().expect("one thread runs the task").send(name).unwrap_or(());
  });
  (Arc::new(task), receiver)
}

fn next(names: &Receiver<String>) -> String {
  names.recv_timeout(TestTimeFactor::from_env().dilated(LIMIT)).expect("the task runs")
}

/// The name of the thread on which `scheduler` runs a task on the spot.
fn thread_of(scheduler: &dyn Scheduler) -> String {
  let (task, names) = naming_task();
  scheduler.schedule_once(TICK, task, inline()).expect("the scheduler is open");
  next(&names)
}

fn assert_refused(scheduler: &dyn Scheduler) {
  let (task, _names) = naming_task();
  let refused = scheduler.schedule_once(TICK, task, inline()).map(drop).expect_err("the scheduler has closed");
  assert!(matches!(refused, ScheduleError::SchedulerShutDown(_)), "{refused:?}");
}

#[test]
fn a_system_that_ticks_often_enough_lends_its_scheduler() {
  for tick in [TICK / 2, TICK] {
    let system = system("ExtensionDelegates", ticking_every(tick));
    let extension = extension_of(&system);

    assert!(!extension.is_dedicated(), "{tick:?}");
    assert_eq!(extension.max_frequency(), system.scheduler().max_frequency());
    let name = thread_of(&extension);
    assert!(name.starts_with("ExtensionDelegates-scheduler-"), "{name}");

    assert_eq!(extension.close(), Ok(()));

    assert!(thread_of(&extension).starts_with("ExtensionDelegates-scheduler-"));
    assert!(thread_of(&*system.scheduler()).starts_with("ExtensionDelegates-scheduler-"));
  }
}

#[test]
fn a_system_that_ticks_too_seldom_makes_the_extension_start_a_scheduler_of_its_own() {
  let system = system("ExtensionDedicated", ticking_every(COARSE_TICK));
  let extension = extension_of(&system);

  assert!(extension.is_dedicated());
  assert_eq!(extension.max_frequency(), 50.0);
  let name = thread_of(&extension);
  assert!(name.starts_with("ExtensionDedicated-cluster-scheduler-"), "{name}");

  assert_eq!(extension.close(), Ok(()));
  assert_eq!(extension.close(), Ok(()));

  assert_refused(&extension);
  assert!(thread_of(&*system.scheduler()).starts_with("ExtensionDedicated-scheduler-"));
}

#[test]
fn a_dedicated_scheduler_repeats_tasks_until_it_is_closed() {
  let system = system("ExtensionRepeats", ticking_every(COARSE_TICK));
  let extension = extension_of(&system);
  let (fixed_rate, at_rate) = naming_task();
  let (fixed_delay, with_delay) = naming_task();
  extension.schedule_at_fixed_rate(TICK, TICK, fixed_rate, inline()).expect("the scheduler is open");
  extension.schedule_with_fixed_delay(TICK, TICK, fixed_delay, inline()).expect("the scheduler is open");
  for names in [&at_rate, &with_delay] {
    for _ in 0..3 {
      assert!(next(names).starts_with("ExtensionRepeats-cluster-scheduler-"));
    }
  }

  assert_eq!(extension.close(), Ok(()));

  // `close` has waited for the tick in progress and dropped the tasks, and with them
  // the senders. So each channel ends after what was sent before.
  let limit = TestTimeFactor::from_env().dilated(LIMIT);
  for names in [at_rate, with_delay] {
    while names.recv_timeout(limit).is_ok() {}
    assert!(names.try_recv().is_err());
  }
  assert!(thread_of(&*system.scheduler()).starts_with("ExtensionRepeats-scheduler-"));
}

/// `cluster/Cluster.scala:508` closes the scheduler of the cluster, not the one of the
/// system. The end of the system does not close the scheduler of the cluster either.
#[test]
fn the_end_of_the_system_leaves_a_dedicated_scheduler_to_its_extension() {
  let mut system = system("ExtensionOutlives", ticking_every(COARSE_TICK));
  let extension = extension_of(&system);

  system.terminate_and_run();

  assert_refused(&*system.scheduler());
  assert!(thread_of(&extension).starts_with("ExtensionOutlives-cluster-scheduler-"));
  assert_eq!(extension.close(), Ok(()));
  assert_refused(&extension);
}

/// Answers every level with one and the same word.
struct OneAnswer(bool);

impl LoggingFilter for OneAnswer {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    self.0
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    self.0
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    self.0
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    self.0
  }
}

/// The texts of the errors on the event stream of `system`.
fn errors_of(system: &mut ActorSystem) -> Receiver<Option<String>> {
  let (report, reports) = channel();
  let report = Mutex::new(report);
  let listener = system.function_ref("errors", move |_sender, message| {
    let text = message.downcast_ref::<Error>().and_then(|error| error.message().map(String::from));
    report.lock().expect("one message at a time").send(text).unwrap_or(());
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
  reports
}

/// Books a task on `scheduler` that holds its thread until the sender speaks or drops.
fn hold_the_thread(scheduler: &dyn Scheduler, limit: Duration) -> Sender<()> {
  let (started, in_tick) = channel();
  let (release, released) = channel();
  let (started, released) = (Mutex::new(started), Mutex::new(released));
  let task = FnSchedulerTask::new(move || {
    started.lock().expect("one thread runs the task").send(()).unwrap_or(());
    released.lock().expect("one thread runs the task").recv_timeout(limit).unwrap_or(());
  });
  scheduler.schedule_once(TICK, Arc::new(task), inline()).expect("the scheduler is open");
  in_tick.recv_timeout(limit).expect("the task holds the thread");
  release
}

/// `Await.result(stop(), getShutdownTimeout)` throws to the caller of `close`
/// (`LightArrayRevolverScheduler.scala:199`, `Cluster.scala:516-519`). The log of the
/// scheduler has no part in it, whether its filter lets errors pass or not (#4007).
#[test]
fn close_returns_the_timeout_of_a_dedicated_scheduler_whatever_the_logging_filter_says() {
  let factor = TestTimeFactor::from_env();
  let (timeout, limit) = (factor.dilated(Duration::from_millis(50)), factor.dilated(LIMIT));
  for lets_pass in [false, true] {
    let mut system = system("ExtensionLateClose", ticking_every(COARSE_TICK));
    let errors = errors_of(&mut system);
    let settings = SchedulerSettings::new(TICK).with_shutdown_timeout(timeout);
    let filter = Arc::new(OneAnswer(lets_pass));
    let log = LogPublisher::with_filter(&system.event_stream(), "extension", LogClass::new(0), filter);
    let extension =
      system.downgrade().start_extension_scheduler(settings, SUFFIX, log).expect("the platform starts a thread");
    let release = hold_the_thread(&extension, limit);

    let closed = extension.close();

    assert_eq!(closed, Err(SchedulerCloseError::TimedOut { timeout }), "the filter lets errors pass: {lets_pass}");
    assert_eq!(extension.close(), Ok(()), "only the call that waited times out");
    assert_refused(&extension);
    release.send(()).expect("the task still holds the thread");
    let log = LogPublisher::new(&system.event_stream(), "test", LogClass::new(0));
    log.log::<&str>(LogLevel::Error, "last", &[]);
    assert_eq!(errors.recv_timeout(limit), Ok(Some(String::from("last"))), "the scheduler does not log the timeout");
    system.terminate_and_run();
  }
}

/// The dispatcher of the system takes the work of the scheduler of an extension as it
/// takes that of its own scheduler: the thread of the scheduler does not run it.
#[test]
fn a_dedicated_scheduler_hands_its_tasks_to_the_dispatcher_of_the_system() {
  let system = system("ExtensionDispatcher", ticking_every(COARSE_TICK));
  let extension = extension_of(&system);
  let (task, names) = naming_task();

  extension.schedule_once(TICK, task, system.downgrade().default_task_executor()).expect("the scheduler is open");

  let name = next(&names);
  assert!(name.starts_with("ExtensionDispatcher-pekko.actor.default-dispatcher-"), "{name}");
}

/// Counts how often it is closed, and runs nothing.
struct Closing {
  frequency: f64,
  closed: Arc<AtomicUsize>,
}

impl Scheduler for Closing {
  fn schedule_once(
    &self,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(AlreadyCancelled))
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.closed.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn max_frequency(&self) -> f64 {
    self.frequency
  }
}

/// `cluster/Cluster.scala:176-187`: the cluster makes the class that the settings of the
/// system name, with its own tick and a thread factory of its own name.
#[test]
fn the_factory_of_the_system_makes_the_dedicated_scheduler() {
  let made = Arc::new(Mutex::new(Vec::new()));
  let closed = Arc::new(AtomicUsize::new(0));
  let (asked, count) = (Arc::clone(&made), Arc::clone(&closed));
  let factory = SchedulerSetup::new(move |settings, _, threads| {
    let tick = settings.setup().get::<SchedulerSettings>().expect("the settings are there").tick_duration();
    let threads: Arc<dyn Any + Send + Sync> = threads;
    let threads = threads.downcast::<MonitorableThreadFactory>().expect("the factory of the system");
    asked.lock().expect("the factory runs once at a time").push((tick, threads.name().to_owned()));
    Arc::new(Closing { frequency: 1.0 / tick.as_secs_f64(), closed: Arc::clone(&count) })
  });
  let system = system("ExtensionFactory", ticking_every(COARSE_TICK).with_setup(factory));

  let extension = extension_of(&system);

  assert!(extension.is_dedicated());
  let made = made.lock().expect("the factory has ended").clone();
  let expected = [(COARSE_TICK, "ExtensionFactory-scheduler"), (TICK, "ExtensionFactory-cluster-scheduler")];
  assert_eq!(made, expected.map(|(tick, name)| (tick, name.to_owned())));
  assert_eq!(extension.close(), Ok(()));
  assert_eq!(extension.close(), Ok(()));
  assert_eq!(closed.load(Ordering::SeqCst), 1);
}

/// A factory may hand out one scheduler again and again, as tests do. That one belongs
/// to the system.
#[test]
fn an_extension_does_not_close_a_scheduler_that_the_factory_gave_the_system_too() {
  let closed = Arc::new(AtomicUsize::new(0));
  let shared = Arc::new(Closing { frequency: 1.0, closed: Arc::clone(&closed) });
  let factory = SchedulerSetup::new(move |_, _, _| Arc::clone(&shared) as Arc<dyn Scheduler>);
  let system = system("ExtensionShares", ActorSystemSetup::empty().with_setup(factory));

  let extension = extension_of(&system);
  assert_eq!(extension.close(), Ok(()));

  assert!(!extension.is_dedicated());
  assert_eq!(closed.load(Ordering::SeqCst), 0);
}
