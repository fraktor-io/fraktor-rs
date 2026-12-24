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

//! Regression tests for [`ActorSystem`] startup initialization state.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::time::Duration;

use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{Clock, ProcessExit};
use portable_atomic::{AtomicI32, AtomicU32, Ordering};

use crate::kernel::{
  actor::{
    actor_system::{
      configuration::SchedulerSettings,
      coordinated_shutdown::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
      ActorSystem,
    },
    extension::ExtensionStartup,
    scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler},
    setup::{ActorProtocol, ActorSystemSetup, BootstrapSetup, SchedulerSetup},
  },
  executor::ShardBoundary,
  message::Envelope,
  sync::Arc,
  tests::ChannelBoundary,
};

#[test]
fn default_protocol_is_fraktor_and_bootstrap_setup_overrides_to_pekko() {
  let default_system = ActorSystem::new("DefaultProtocol", Arc::new(ChannelBoundary::new()));
  assert_eq!(default_system.guardian().path().root().address().protocol(), "fraktor");
  assert_eq!(default_system.guardian().path().to_string(), "fraktor://DefaultProtocol/user");

  let pekko_setup = ActorSystemSetup::empty().with_setup(BootstrapSetup::new().with_protocol(ActorProtocol::Pekko));
  let pekko_system = ActorSystem::with_setup("PekkoCompat", Arc::new(ChannelBoundary::new()), pekko_setup);
  assert_eq!(pekko_system.guardian().path().root().address().protocol(), "pekko");
  assert_eq!(pekko_system.guardian().path().to_string(), "pekko://PekkoCompat/user");
}

#[test]
fn with_extensions_marks_actor_system_initialized() {
  let system =
    ActorSystem::with_extensions("InitWithExtensions", Arc::new(ChannelBoundary::new()), ExtensionStartup::new())
      .expect("actor system with empty extension startup must start");

  assert!(system.downgrade().is_initialized());
  system.downgrade().assert_initialized();
}

#[test]
fn new_and_try_with_setup_mark_actor_system_initialized() {
  let standard = ActorSystem::new("InitNew", Arc::new(ChannelBoundary::new()));
  assert!(standard.downgrade().is_initialized());
  standard.downgrade().assert_initialized();

  let configured =
    ActorSystem::try_with_setup("InitTryWithSetup", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty())
      .expect("actor system with empty setup must start");
  assert!(configured.downgrade().is_initialized());
  configured.downgrade().assert_initialized();
}

/// `if (!terminating) loadExtensions()` (`ActorSystem.scala:1103-1104`): the
/// system is handed over without its extensions, and goes on to end.
#[test]
fn a_system_told_to_end_while_it_starts_loads_no_extension() {
  let system = ActorSystem::start("ToldToEnd", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty(), None);
  system.terminate();

  let mut is_loading = false;
  let started = system.try_with_library_extensions(|_| {
    is_loading = true;
    Ok(())
  });

  assert!(started.is_ok(), "the start fails");
  assert!(!is_loading, "the start goes on to the extensions");
}

const TICK: Duration = Duration::from_millis(10);

/// A clock that stands at zero for the given number of reads and then shows a
/// time ten ticks later.
struct JumpingClock {
  reads_left: AtomicI32,
}

impl JumpingClock {
  fn has_jumped(&self) -> bool {
    self.reads_left.load(Ordering::SeqCst) < 0
  }
}

impl Clock for JumpingClock {
  fn monotonic(&self) -> Duration {
    if self.reads_left.fetch_sub(1, Ordering::SeqCst) > 0 {
      Duration::ZERO
    } else {
      TICK * 10
    }
  }
}

/// Starts a system with one task on its scheduler. The task counts its runs in
/// `runs` and comes due once the system has read the clock `reads` times.
fn start_with_a_task(reads: i32, runs: &Arc<AtomicU32>) -> (ActorSystem, Arc<JumpingClock>) {
  let clock = Arc::new(JumpingClock { reads_left: AtomicI32::new(i32::MAX) });
  let (used, runs) = (Arc::clone(&clock), Arc::clone(runs));
  let wheel = move || {
    let wheel = LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), Arc::<JumpingClock>::clone(&used));
    let runs = Arc::clone(&runs);
    let task = FnSchedulerTask::new(move || {
      runs.fetch_add(1, Ordering::SeqCst);
    });
    wheel.schedule_once(TICK, Arc::new(task), Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
    while wheel.next_tick() == TickOutcome::Advanced {}
    used.reads_left.store(reads, Ordering::SeqCst);
    Arc::new(wheel) as Arc<dyn Scheduler>
  };
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSetup::new(wheel));
  (ActorSystem::with_setup("StartWithATask", Arc::new(ChannelBoundary::new()), setup), clock)
}

/// A system that starts drives itself until nothing is left. A task of its
/// scheduler that comes due meanwhile does not cut that short.
#[test]
fn a_task_that_comes_due_while_a_system_starts_leaves_no_work_behind() {
  let mut reads = 0;
  loop {
    let runs = Arc::new(AtomicU32::new(0));
    let (mut system, clock) = start_with_a_task(reads, &runs);
    if !clock.has_jumped() {
      break;
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the start did not run the task that came due at read {reads}");
    assert!(!system.run_one(), "the start left work behind when the task came due at read {reads}");
    reads += 1;
  }
  assert!(reads > 0, "the start read no clock");
}

/// Refuses every thread, and notes its name.
#[derive(Default)]
struct RefusedThreads(spin::Mutex<Vec<String>>);

impl ThreadSpawner for RefusedThreads {
  fn spawn(&self, name: &str, _task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    self.0.lock().push(String::from(name));
    Err(NoThread::new("no thread is left".into()))
  }
}

struct NoExit;

impl ProcessExit for NoExit {
  fn exit(&self, _exit_code: i32) {}
}

/// A boundary whose platform has no thread left.
struct ExhaustedBoundary {
  channel: ChannelBoundary,
  threads: Arc<RefusedThreads>,
}

impl ExhaustedBoundary {
  fn new() -> Self {
    Self { channel: ChannelBoundary::new(), threads: Arc::default() }
  }
}

impl ShardBoundary for ExhaustedBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.channel.monotonic_time()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::<RefusedThreads>::clone(&self.threads))
  }

  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    Some(Arc::new(NoExit))
  }

  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  fn close(&self) {
    self.channel.close();
  }
}

/// `ActorSystem.scala:996`: the scheduler starts its thread while it is made
/// (`LightArrayRevolverScheduler.scala:373`), and an error of that start leaves
/// the constructor of the system. No system ends then. The coordinated shutdown
/// of one that did would ask for a thread as well, to end the process.
#[test]
fn a_refused_scheduler_thread_fails_the_start_and_leaves_no_system() {
  let boundary = Arc::new(ExhaustedBoundary::new());
  let config = CoordinatedShutdownConfig { exit_process: true, ..CoordinatedShutdownConfig::default() };
  let setup = ActorSystemSetup::empty().with_setup(CoordinatedShutdownSettings::try_from(config).expect("settings"));

  let failure = ActorSystem::try_with_setup("refused", Arc::<ExhaustedBoundary>::clone(&boundary), setup)
    .expect_err("the scheduler has no thread");

  assert_eq!(failure.to_string(), "unable to start the thread of the scheduler: no thread is left");
  let cause = failure.with_cause_ref::<NoThread, _>(|refused| refused.cause().to_string());
  assert_eq!(cause, Ok(Some(String::from("no thread is left"))));
  assert_eq!(*boundary.threads.0.lock(), ["refused-scheduler-1"], "nobody else asks for a thread");
  assert_eq!(Arc::strong_count(&boundary), 1, "the failed start leaves something behind");
}

#[test]
#[should_panic(expected = "unable to start the thread of the scheduler: no thread is left")]
fn a_refused_scheduler_thread_panics_out_of_a_constructor_without_a_result() {
  ActorSystem::new("refused", Arc::new(ExhaustedBoundary::new()));
}
