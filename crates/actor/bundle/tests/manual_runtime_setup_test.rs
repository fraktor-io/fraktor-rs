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

//! Classic systems that `ManualRuntimeSetup` starts, which run only in the calls of the
//! test.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ManualRuntimeSetup, StdRuntimeSetup};
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogPublisher};
use fraktor_actor_kernel::kernel::actor::scheduler::extension::ExtensionScheduler;
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, Scheduler};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup, Setup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

type Threads = Arc<Mutex<Vec<ThreadId>>>;

/// Notes the thread of each message.
struct Notes(Threads);

impl Actor for Notes {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.0.lock().expect("one actor").push(thread::current().id());
    Ok(())
  }
}

/// Checks that `system` runs its actors in the calls of this thread, and nowhere else.
fn runs_in_the_calls_of_the_caller(system: &mut ActorSystem) {
  let threads = Threads::default();
  let noted = Arc::clone(&threads);
  let actor = system.actor_of(Props::new(move || Notes(Arc::clone(&noted))));
  let count = || threads.lock().expect("no actor panics").len();
  for _ in 0..3 {
    actor.tell((), system.dead_letters());
  }
  thread::sleep(dilated(Duration::from_millis(20)));
  assert_eq!(count(), 0, "nothing runs before the caller drives the system");
  assert!(system.run_one());
  assert_eq!(count(), 1, "one step delivers one message");
  assert_eq!(system.downgrade().run_one_checked(), Ok(true));
  assert_eq!(count(), 2, "the checked step does the same");
  system.run_until_idle();
  assert_eq!(*threads.lock().expect("no actor panics"), [thread::current().id(); 3]);
}

#[test]
fn the_caller_drives_the_system() {
  let mut system = ActorSystem::create_with_setup("Manual", ManualRuntimeSetup::new()).expect("the system starts");
  assert!(!system.run_one(), "the start leaves no work behind");
  runs_in_the_calls_of_the_caller(&mut system);
  system.close().expect("`close` drives the system to its end");
}

#[test]
fn a_test_replaces_the_runtime_of_the_application() {
  let application = ActorSystemSetup::from(StdRuntimeSetup);
  for setup in [
    application.clone().and(ManualRuntimeSetup::new()),
    application.and(ManualRuntimeSetup::with_clock(Arc::new(MovedByHand::default()))),
  ] {
    let mut system = ActorSystem::create_with_setup("Replaced", setup).expect("the system starts");
    runs_in_the_calls_of_the_caller(&mut system);
    system.close().expect("`close` drives the system to its end");
  }
}

#[test]
fn one_setup_starts_several_systems() {
  let setup = ManualRuntimeSetup::new();
  for name in ["First", "Second"] {
    let mut system = ActorSystem::create_with_setup(name, setup.clone()).expect(name);
    runs_in_the_calls_of_the_caller(&mut system);
  }
}

/// A clock that shows the milliseconds a test has set.
#[derive(Default)]
struct MovedByHand(AtomicU64);

impl Clock for MovedByHand {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::SeqCst))
  }
}

/// Asks the actor for a message to itself after this delay.
struct After(Duration);

/// What happened to an actor that waits.
#[derive(Default)]
struct Seen {
  waits: AtomicUsize,
  runs: AtomicUsize,
}

/// Counts the messages whose time has come.
struct Waits(Arc<Seen>);

impl Actor for Waits {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<After>() {
      | Some(After(delay)) => {
        context.timers().start_single_timer("after", Message::new(()), *delay).expect("the system runs");
        self.0.waits.fetch_add(1, Ordering::SeqCst);
      },
      | None => {
        self.0.runs.fetch_add(1, Ordering::SeqCst);
      },
    }
    Ok(())
  }
}

/// Drives `system` until `count` shows something. The guardian creates an actor on a
/// thread when the application brings the prerequisites of dispatchers.
fn drive_until(system: &mut ActorSystem, count: &AtomicUsize) {
  let deadline = Instant::now() + dilated(Duration::from_secs(20));
  system.run_until_idle();
  while count.load(Ordering::SeqCst) == 0 {
    assert!(Instant::now() < deadline, "the actor gets its message");
    thread::sleep(dilated(Duration::from_millis(1)));
    system.run_until_idle();
  }
}

/// Lets an actor wait for `delay`, and returns what it has seen.
fn wait_for(system: &mut ActorSystem, delay: Duration) -> Arc<Seen> {
  let seen = Arc::<Seen>::default();
  let counted = Arc::clone(&seen);
  let actor = system.actor_of(Props::new(move || Waits(Arc::clone(&counted))));
  actor.tell(After(delay), system.dead_letters());
  drive_until(system, &seen.waits);
  seen
}

#[test]
fn the_scheduler_has_a_thread_in_real_time() {
  let mut system = ActorSystem::create_with_setup("RealTime", ManualRuntimeSetup::new()).expect("the system starts");
  let seen = wait_for(&mut system, Duration::from_millis(10));
  drive_until(&mut system, &seen.runs);
}

/// Starts the scheduler of an extension that ticks more often than the system, with a
/// task that counts its run in `runs` after `delay`.
fn extension_with_a_task(system: &ActorSystem, delay: Duration, runs: &Arc<AtomicUsize>) -> ExtensionScheduler {
  let log = LogPublisher::new(&system.event_stream(), "extension", LogClass::new(0));
  let settings = SchedulerSettings::new(Duration::from_millis(20));
  let extension = system.downgrade().start_extension_scheduler(settings, "extension", log).expect("no thread fails");
  assert!(extension.is_dedicated());
  let runs = Arc::clone(runs);
  let task = FnSchedulerTask::new(move || {
    runs.fetch_add(1, Ordering::SeqCst);
  });
  extension.schedule_once(delay, Arc::new(task), Arc::new(InlineTaskExecutor::new())).expect("the scheduler is open");
  extension
}

#[test]
fn time_moves_only_with_the_clock_and_in_the_calls_of_the_caller() {
  let other = || ClockSetup::new(Arc::new(MovedByHand::default()));
  // Signals of the application would give the scheduler a thread, and a second clock could go ahead.
  let applications = [
    ActorSystemSetup::empty(),
    std_dispatcher_prerequisites().into(),
    other().into(),
    std_dispatcher_prerequisites().and(other()),
  ];
  for (case, application) in applications.into_iter().enumerate() {
    let clock = Arc::new(MovedByHand::default());
    let setup = application
      .and(SchedulerSettings::new(Duration::from_millis(200)))
      .and(ManualRuntimeSetup::with_clock(clock.clone()));
    let mut system = ActorSystem::create_with_setup("ByHand", setup).expect("the system starts");
    let runs = &wait_for(&mut system, Duration::from_secs(60)).runs;
    let ticks = Arc::new(AtomicUsize::new(0));
    let _extension = extension_with_a_task(&system, Duration::from_secs(60), &ticks);

    system.run_until_idle();
    assert_eq!(runs.load(Ordering::SeqCst), 0, "case {case}: the clock stands still");

    clock.0.store(120_000, Ordering::SeqCst);
    thread::sleep(dilated(Duration::from_millis(50)));
    assert_eq!(runs.load(Ordering::SeqCst), 0, "case {case}: nothing moves behind the caller");
    assert_eq!(ticks.load(Ordering::SeqCst), 0, "case {case}: nor does the scheduler of an extension");

    system.run_until_idle();
    assert_eq!(runs.load(Ordering::SeqCst), 1, "case {case}: the actor runs in the call of the caller");
    assert_eq!(ticks.load(Ordering::SeqCst), 1, "case {case}: and so does the task of the extension");
  }
}
