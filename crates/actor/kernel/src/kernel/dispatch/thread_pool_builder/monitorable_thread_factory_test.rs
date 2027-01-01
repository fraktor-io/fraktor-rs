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

//! Unit tests for the factory of the threads of a system.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;
use core::any::Any;
use core::error::Error;
use core::time::Duration;
use std::panic::panic_any;

use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::{NoThread, ThreadFactory, ThreadNumbers, ThreadSpawner};
use fraktor_actor_port::{PanicPayload, WakeSignal, WakeSignalFactory};
use portable_atomic::{AtomicBool, Ordering};

use super::MonitorableThreadFactory;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::{IllegalStateError, UnsupportedOperationError};
use crate::kernel::actor::logging::{
  filter::{LoggingFilter, LoggingFilterSetup},
  ActorLogClass, Error as LogError, LogClass, LogEvent, LogLevel, LogPublisher,
};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::event::{EventClass, EventStream};
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{ChannelBoundary, RunningClock, UnwindCatcher};

/// Records the name of each thread that it is asked for, refuses the names in
/// `refused`, and runs the tasks of the others on the caller.
#[derive(Default)]
struct Threads {
  asked: spin::Mutex<Vec<String>>,
  refused: Vec<&'static str>,
}

impl ThreadSpawner for Threads {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    self.asked.lock().push(String::from(name));
    if self.refused.contains(&name) {
      return Err(NoThread::new(Box::new(IllegalStateError::new(String::from("too many threads")))));
    }
    task();
    Ok(())
  }
}

fn factory_on(threads: &Arc<Threads>) -> MonitorableThreadFactory {
  MonitorableThreadFactory::new("sys", Some(threads.clone()))
}

fn nothing() -> Box<dyn FnOnce() + Send> {
  Box::new(|| {})
}

#[test]
fn copies_with_other_names_share_the_counter() {
  let threads = Arc::new(Threads::default());
  let factory = factory_on(&threads);
  let pool = factory.with_name("sys-pool");

  for factory in [&factory, &pool, &factory, &pool.with_name("other"), &pool.clone()] {
    factory.new_thread(nothing()).start().expect("a thread starts");
  }

  assert_eq!(*threads.asked.lock(), ["sys-1", "sys-pool-2", "sys-3", "other-4", "sys-pool-5"]);
  assert_eq!((factory.name(), pool.name()), ("sys", "sys-pool"));
}

#[test]
fn a_refused_thread_keeps_its_number_and_its_task_does_not_run() {
  let threads = Arc::new(Threads { refused: vec!["sys-1"], ..Threads::default() });
  let factory = factory_on(&threads);

  let refused = factory.new_thread(Box::new(|| panic!("the refused task runs"))).start().unwrap_err();
  factory.new_thread(nothing()).start().expect("a thread starts");

  assert_eq!(refused.source().map(ToString::to_string).as_deref(), Some("too many threads"));
  assert_eq!(*threads.asked.lock(), ["sys-1", "sys-2"]);
}

/// `ThreadPoolBuilder.scala:251`: a thread takes its number when it is made.
#[test]
fn threads_are_numbered_as_they_are_made_whether_or_not_they_start() {
  let threads = Arc::new(Threads::default());
  let factory = factory_on(&threads);

  let first = factory.new_thread(nothing());
  drop(factory.new_thread(Box::new(|| panic!("the task of a dropped thread runs"))));
  let third = factory.new_thread(nothing());
  assert_eq!((first.name(), third.name()), ("sys-1", "sys-3"));
  assert!(threads.asked.lock().is_empty(), "a thread has started by itself");

  third.start().expect("a thread starts");
  first.start().expect("a thread starts");

  assert_eq!(*threads.asked.lock(), ["sys-3", "sys-1"]);
}

#[test]
fn without_threads_every_start_is_refused() {
  let factory = MonitorableThreadFactory::new("sys", None);

  let refused = factory.new_thread(nothing()).start().unwrap_err();

  assert!(refused.source().is_some_and(|cause| cause.is::<UnsupportedOperationError>()), "{refused:?}");
}

/// `AbstractDispatcher.scala:517-520`: a receiver that knows the type gives its
/// threads a name of their own.
#[test]
fn a_receiver_can_rename_the_factory_that_it_got() {
  let threads = Arc::new(Threads::default());
  let received: Arc<dyn ThreadFactory> = Arc::from(Box::new(factory_on(&threads)) as Box<dyn ThreadFactory>);

  let known: &dyn Any = &*received;
  let monitorable = known.downcast_ref::<MonitorableThreadFactory>().expect("the factory of a system");
  monitorable.with_name("sys-mine").new_thread(nothing()).start().expect("a thread starts");
  received.new_thread(nothing()).start().expect("a thread starts");

  assert_eq!(*threads.asked.lock(), ["sys-mine-1", "sys-2"]);
}

#[test]
fn uncaught_failure_logs_once_on_original_copies_and_after_stream_drop() {
  let mut observer = ActorSystem::new("FactoryLogObserver", Arc::new(ChannelBoundary::new()));
  let seen = Arc::new(spin::Mutex::new(Vec::<(String, Option<String>)>::new()));
  let sink = Arc::clone(&seen);
  let listener = observer.function_ref("error-listener", move |_sender, message| {
    if let Some(error) = message.downcast_ref::<LogError>() {
      sink.lock().push((String::from(error.log_source()), error.message().map(String::from)));
    }
  });
  let stream = EventStream::new(observer.downgrade(), false);
  stream.set_log_level(LogLevel::Error);
  assert!(stream.subscribe(Some(listener), EventClass::of::<LogError>()));

  let threads = Arc::new(Threads::default());
  let filter = stream.make_logging_filter(&ActorSystemSetup::empty());
  let log = LogPublisher::with_filter(&stream, "org.apache.pekko.actor.ActorSystemImpl(sys)", LogClass::new(0), filter);
  let factory =
    factory_on(&threads).with_uncaught_handler(Arc::new(UnwindCatcher), stream.bus(), stream.log_level_handle(), log);
  let copy = factory.with_name("sys-copy");

  factory.new_thread(nothing()).start().expect("returning task starts");
  factory.new_thread(Box::new(|| panic!("boom"))).start().expect("failing task starts");
  drop(stream);
  copy.new_thread(Box::new(|| panic!("copy boom"))).start().expect("copy failing task starts");

  assert_eq!(
    *seen.lock(),
    [
      (
        String::from("org.apache.pekko.actor.ActorSystemImpl(sys)"),
        Some(String::from("Uncaught error from thread [sys-2]")),
      ),
      (
        String::from("org.apache.pekko.actor.ActorSystemImpl(sys)"),
        Some(String::from("Uncaught error from thread [sys-copy-3]")),
      ),
    ]
  );
  observer.terminate_and_run();
}

#[test]
fn uncaught_failure_with_default_filter_logs_after_system_and_stream_drop() {
  let mut observer = ActorSystem::new("FactoryOutliveObserver", Arc::new(ChannelBoundary::new()));
  let seen = Arc::new(spin::Mutex::new(Vec::<(String, Option<String>)>::new()));
  let sink = Arc::clone(&seen);
  let listener = observer.function_ref("error-listener", move |_sender, message| {
    if let Some(error) = message.downcast_ref::<LogError>() {
      sink.lock().push((String::from(error.log_source()), error.message().map(String::from)));
    }
  });
  let threads = Arc::new(Threads::default());
  let boundary = Arc::new(OutliveBoundary { channel: ChannelBoundary::new(), threads: Arc::clone(&threads) });
  let target =
    ActorSystem::with_setup_and_failure_catcher("OutliveSys", boundary, RunningClock::setup(), Arc::new(UnwindCatcher));
  assert!(target.event_stream().subscribe(Some(listener), EventClass::of::<LogError>()));
  let factory = target.downgrade().thread_factory();
  let pending = factory.new_thread(Box::new(|| panic!("late boom")));
  // Drop the target system (and its only EventStream handle) before either
  // thread fails.
  drop(target);

  pending.start().expect("thread created before drop starts");
  factory.new_thread(Box::new(|| panic!("post-drop boom"))).start().expect("thread created after drop starts");

  assert_eq!(
    *seen.lock(),
    [
      (
        String::from("org.apache.pekko.actor.ActorSystemImpl(OutliveSys)"),
        Some(String::from("Uncaught error from thread [OutliveSys-1]")),
      ),
      (
        String::from("org.apache.pekko.actor.ActorSystemImpl(OutliveSys)"),
        Some(String::from("Uncaught error from thread [OutliveSys-2]")),
      ),
    ]
  );
  observer.terminate_and_run();
}

struct OutliveBoundary {
  channel: ChannelBoundary,
  threads: Arc<Threads>,
}

impl ShardBoundary for OutliveBoundary {
  fn close(&self) {
    self.channel.close();
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::<Threads>::clone(&self.threads))
  }
}

type HeldTask = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct HeldTasks {
  tasks: spin::Mutex<Vec<(String, HeldTask)>>,
}

impl ThreadSpawner for HeldTasks {
  fn spawn(&self, name: &str, task: HeldTask) -> Result<(), NoThread> {
    self.tasks.lock().push((String::from(name), task));
    Ok(())
  }
}

struct NoopSignal;

impl WakeSignal for NoopSignal {
  fn wait(&self, _timeout: Duration) -> bool {
    false
  }

  fn notify(&self) {}
}

struct NoopSignalFactory;

impl WakeSignalFactory for NoopSignalFactory {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(NoopSignal)
  }
}

struct HeldSchedulerBoundary {
  channel: ChannelBoundary,
  threads: Arc<HeldTasks>,
}

impl ShardBoundary for HeldSchedulerBoundary {
  fn close(&self) {
    self.channel.close();
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    Some(Arc::new(UnwindCatcher))
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::<HeldTasks>::clone(&self.threads))
  }
}

struct DropMark(Arc<AtomicBool>);

impl Drop for DropMark {
  fn drop(&mut self) {
    self.0.store(true, Ordering::SeqCst);
  }
}

struct StreamHoldingFilter {
  stream: EventStream,
  dropped: Arc<AtomicBool>,
}

impl Drop for StreamHoldingFilter {
  fn drop(&mut self) {
    self.stream.set_log_level(LogLevel::Info);
    self.dropped.store(true, Ordering::SeqCst);
  }
}

impl LoggingFilter for StreamHoldingFilter {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }
}

/// Panics as it is dropped.
struct LoudFailure(Arc<AtomicBool>);

impl Drop for LoudFailure {
  fn drop(&mut self) {
    self.0.store(true, Ordering::SeqCst);
    panic!("expected panic of the drop of a failure");
  }
}

#[test]
fn a_managed_thread_without_a_log_drops_its_failure_quietly() {
  let system = ActorSystem::new("GoneLog", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), false);
  let threads = Arc::new(Threads::default());
  let filter = stream.make_logging_filter(&ActorSystemSetup::empty());
  let log = LogPublisher::with_filter(&stream, "log", LogClass::new(0), filter);
  let factory =
    factory_on(&threads).with_uncaught_handler(Arc::new(UnwindCatcher), stream.bus(), stream.log_level_handle(), log);
  let (managed, release) = factory.for_managed_thread("managed");
  release.expect("managed thread has a release handle")();
  drop((factory, stream));

  let dropped = Arc::new(AtomicBool::new(false));
  let failure = LoudFailure(Arc::clone(&dropped));
  managed.new_thread(Box::new(move || panic_any(failure))).start().expect("no panic leaves the thread");

  assert!(dropped.load(Ordering::SeqCst), "the failure is gone");
}

/// A pool of the system starts its threads itself, and hands over what ends them
/// (`ActorSystem.scala:875-880`, `ThreadPoolBuilder.scala:255-261`).
#[test]
fn the_end_of_a_thread_of_a_pool_is_logged_once_unless_the_log_is_off() {
  for (level, is_logged) in [(LogLevel::Error, true), (LogLevel::Off, false)] {
    let mut observer = ActorSystem::new("PoolLogObserver", Arc::new(ChannelBoundary::new()));
    let seen = Arc::new(spin::Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let listener = observer.function_ref("error-listener", move |_sender, message| {
      if let Some(error) = message.downcast_ref::<LogError>() {
        sink.lock().push((error.message().map(String::from), error.cause_message().map(String::from)));
      }
      panic!("expected panic of the log handler");
    });
    let stream = EventStream::new(observer.downgrade(), false);
    stream.set_log_level(level);
    stream.subscribe(Some(listener), EventClass::of::<LogError>());
    let filter = stream.make_logging_filter(&ActorSystemSetup::empty());
    let log = LogPublisher::with_filter(&stream, "log", LogClass::new(0), filter);
    let threads = Arc::new(Threads::default());
    let factory =
      factory_on(&threads).with_uncaught_handler(Arc::new(UnwindCatcher), stream.bus(), stream.log_level_handle(), log);

    let left = factory.numbers().uncaught("sys-pool-1", Box::new("boom"));

    assert!(left.is_none(), "nothing of a text is left to drop");
    let logged = (Some(String::from("Uncaught error from thread [sys-pool-1]")), Some(String::from("boom")));
    assert_eq!(*seen.lock(), if is_logged { vec![logged] } else { Vec::new() }, "at {level:?}");
    drop((factory, stream));
    observer.terminate_and_run();
  }
}

/// The drop of a failure may wait for a task that only the thread of the pool can run.
#[test]
fn the_failure_of_a_thread_of_a_pool_is_left_to_the_thread() {
  let observer = ActorSystem::new("PoolLeftObserver", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(observer.downgrade(), false);
  let filter = stream.make_logging_filter(&ActorSystemSetup::empty());
  let log = LogPublisher::with_filter(&stream, "log", LogClass::new(0), filter);
  let threads = Arc::new(Threads::default());
  let factory =
    factory_on(&threads).with_uncaught_handler(Arc::new(UnwindCatcher), stream.bus(), stream.log_level_handle(), log);
  let numbers = factory.numbers().clone();
  let mut log_holders = Some((factory, stream));
  for is_gone in [false, true] {
    let dropped = Arc::new(AtomicBool::new(false));

    let left = numbers.uncaught("sys-pool-1", Box::new(LoudFailure(Arc::clone(&dropped))));

    assert!(!dropped.load(Ordering::SeqCst), "the log is gone: {is_gone}");
    ignore_unwind(|| drop(left));
    assert!(dropped.load(Ordering::SeqCst), "the log is gone: {is_gone}");
    drop(log_holders.take());
  }
}

/// Panics with a [`LoudFailure`] when it is asked about an error.
struct ThrowingFilter(Arc<AtomicBool>);

impl LoggingFilter for ThrowingFilter {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    panic_any(LoudFailure(Arc::clone(&self.0)))
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }
}

/// A panic of the log may hold a value of the user too, whose drop waits for the thread of the pool.
#[test]
fn what_the_log_panics_with_is_left_to_the_thread_of_the_pool() {
  let observer = ActorSystem::new("PoolThrowObserver", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(observer.downgrade(), false);
  let (failed, thrown) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
  let log =
    LogPublisher::with_filter(&stream, "log", LogClass::new(0), Arc::new(ThrowingFilter(Arc::clone(&thrown))) as _);
  let threads = Arc::new(Threads::default());
  let factory =
    factory_on(&threads).with_uncaught_handler(Arc::new(UnwindCatcher), stream.bus(), stream.log_level_handle(), log);
  for is_text in [true, false] {
    let failure: PanicPayload = if is_text { Box::new("boom") } else { Box::new(LoudFailure(Arc::clone(&failed))) };

    let left = factory.numbers().uncaught("sys-pool-1", failure);

    let dropped = || [&thrown, &failed].map(|flag| flag.load(Ordering::SeqCst));
    let too_early = dropped();
    ignore_unwind(|| drop(left));
    assert_eq!(too_early, [false, false], "the thread drops both when it has no more tasks");
    assert_eq!(dropped(), [true, !is_text], "nothing is left behind");
    thrown.store(false, Ordering::SeqCst);
  }
}

#[test]
fn managed_scheduler_thread_logs_before_release_and_releases_stream_and_filter_on_system_drop() {
  let mut observer = ActorSystem::new("ManagedLogObserver", Arc::new(ChannelBoundary::new()));
  let seen = Arc::new(spin::Mutex::new(Vec::<(String, Option<String>)>::new()));
  let sink = Arc::clone(&seen);
  let listener = observer.function_ref("error-listener", move |_sender, message| {
    if let Some(error) = message.downcast_ref::<LogError>() {
      sink.lock().push((String::from(error.log_source()), error.message().map(String::from)));
    }
  });
  let stream = EventStream::new(observer.downgrade(), false);
  stream.set_log_level(LogLevel::Error);
  assert!(stream.subscribe(Some(listener), EventClass::of::<LogError>()));

  let threads = Arc::new(Threads::default());
  let filter = stream.make_logging_filter(&ActorSystemSetup::empty());
  let log = LogPublisher::with_filter(&stream, "org.apache.pekko.actor.ActorSystemImpl(sys)", LogClass::new(0), filter);
  let factory =
    factory_on(&threads).with_uncaught_handler(Arc::new(UnwindCatcher), stream.bus(), stream.log_level_handle(), log);
  let (managed, release) = factory.for_managed_thread("sys-scheduler");
  managed.new_thread(Box::new(|| panic!("managed boom"))).start().expect("managed failing task starts");
  assert_eq!(
    *seen.lock(),
    [(
      String::from("org.apache.pekko.actor.ActorSystemImpl(sys)"),
      Some(String::from("Uncaught error from thread [sys-scheduler-1]")),
    )]
  );
  release.expect("managed thread has a release handle")();

  let held = Arc::new(HeldTasks::default());
  let filter_dropped = Arc::new(AtomicBool::new(false));
  let subscriber_dropped = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&filter_dropped);
  let setup = RunningClock::setup().with_setup(DispatcherPrerequisites::new(Arc::new(NoopSignalFactory))).with_setup(
    LoggingFilterSetup::new(move |stream| {
      Arc::new(StreamHoldingFilter { stream: stream.clone(), dropped: Arc::clone(&flag) }) as Arc<dyn LoggingFilter>
    }),
  );
  let boundary = Arc::new(HeldSchedulerBoundary { channel: ChannelBoundary::new(), threads: Arc::clone(&held) });
  let mut system = ActorSystem::with_setup("HeldSchedulerDrop", boundary, setup);
  let mark = DropMark(Arc::clone(&subscriber_dropped));
  let subscriber = system.function_ref("drop-subscriber", move |_sender, _message| {
    let _mark = &mark;
  });
  let sys_stream = system.event_stream();
  assert!(sys_stream.subscribe(Some(subscriber.clone()), EventClass::any()));
  assert_eq!(held.tasks.lock().len(), 1, "the default scheduler thread was spawned and is still held");

  drop(subscriber);
  drop(sys_stream);
  drop(system);

  assert_eq!(held.tasks.lock().len(), 1, "the scheduler thread closure is still held across system drop");
  assert!(
    filter_dropped.load(Ordering::SeqCst),
    "the held scheduler thread must not retain the logging filter after system drop"
  );
  assert!(
    subscriber_dropped.load(Ordering::SeqCst),
    "the held scheduler thread must not retain the event stream bus after system drop"
  );
  drop(held);
  observer.terminate_and_run();
}
