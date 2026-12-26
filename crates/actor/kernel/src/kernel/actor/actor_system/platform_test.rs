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

//! Unit tests for the uptime and the thread factory of an actor system.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::error::Error;
use core::time::Duration;

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::UnsupportedOperationError;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;
use crate::kernel::tests::RunningClock;
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};

/// A boundary whose platform time the test sets.
struct PlatformBoundary {
  now: spin::Mutex<Option<Duration>>,
  threads: Option<Arc<NotedThreads>>,
}

impl PlatformBoundary {
  fn new(now: Option<Duration>) -> Self {
    Self { now: spin::Mutex::new(now), threads: None }
  }

  fn with_threads(now: Option<Duration>) -> (Arc<Self>, Arc<NotedThreads>) {
    let threads = Arc::new(NotedThreads::default());
    (Arc::new(Self { threads: Some(threads.clone()), ..Self::new(now) }), threads)
  }

  fn set_now(&self, now: Duration) {
    *self.now.lock() = Some(now);
  }
}

/// Notes the name of each thread, and never runs its task.
#[derive(Default)]
struct NotedThreads(spin::Mutex<Vec<String>>);

impl ThreadSpawner for NotedThreads {
  fn spawn(&self, name: &str, _task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    self.0.lock().push(String::from(name));
    Ok(())
  }
}

impl ShardBoundary for PlatformBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    *self.now.lock()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    self.threads.clone().map(|threads| threads as Arc<dyn ThreadSpawner>)
  }

  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}
}

#[test]
fn uptime_counts_whole_seconds_from_the_start_of_the_system() {
  let boundary = Arc::new(PlatformBoundary::new(Some(Duration::from_secs(100))));
  let system = ActorSystem::new("uptime", boundary.clone());
  assert_eq!(system.uptime(), 0);
  boundary.set_now(Duration::from_millis(100_999));
  assert_eq!(system.uptime(), 0);
  boundary.set_now(Duration::from_secs(101));
  assert_eq!(system.uptime(), 1);
  boundary.set_now(Duration::from_secs(165));
  assert_eq!(system.uptime(), 65);
}

#[test]
fn uptime_stays_zero_when_the_boundary_has_no_time() {
  let boundary = Arc::new(PlatformBoundary::new(None));
  let system = ActorSystem::with_setup("uptime", boundary, RunningClock::setup());
  assert_eq!(system.uptime(), 0);
}

#[test]
fn the_threads_of_a_system_have_its_name() {
  let (boundary, threads) = PlatformBoundary::with_threads(None);
  let system = ActorSystem::with_setup("threads", boundary, RunningClock::setup());

  for _ in 0..2 {
    system.thread_factory().new_thread(Box::new(|| {})).start().expect("a thread starts");
  }

  assert_eq!(*threads.0.lock(), ["threads-1", "threads-2"]);
}

/// `ActorSystem.scala:996, 1177-1185`: the system makes its scheduler before
/// anybody else has the factory, and gives it a copy with a name of its own.
#[test]
fn the_scheduler_of_a_system_has_the_first_thread() {
  let (boundary, threads) = PlatformBoundary::with_threads(Some(Duration::ZERO));
  let system = ActorSystem::new("threads", boundary);

  system.thread_factory().new_thread(Box::new(|| {})).start().expect("a thread starts");

  assert_eq!(*threads.0.lock(), ["threads-scheduler-1", "threads-2"]);
}

#[test]
fn a_platform_without_threads_refuses_every_start() {
  let system = ActorSystem::with_setup("no-threads", Arc::new(PlatformBoundary::new(None)), RunningClock::setup());

  let refused = system.thread_factory().new_thread(Box::new(|| panic!("the task runs"))).start().unwrap_err();

  let cause = refused.source().and_then(|cause| cause.downcast_ref::<UnsupportedOperationError>());
  assert!(cause.is_some(), "{refused:?}");
}
