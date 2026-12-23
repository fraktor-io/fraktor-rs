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

use alloc::string::ToString;
use core::time::Duration;

use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;
use portable_atomic::{AtomicI32, AtomicU32, Ordering};

use crate::kernel::{
  actor::{
    actor_system::{configuration::SchedulerSettings, ActorSystem},
    extension::ExtensionStartup,
    scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler},
    setup::{ActorProtocol, ActorSystemSetup, BootstrapSetup, SchedulerSetup},
  },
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
