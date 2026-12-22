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
use core::time::Duration;

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;
use fraktor_actor_port::ThreadFactory;

/// A boundary whose platform time the test sets, and whose factory records
/// the name of the system that asked for it.
struct PlatformBoundary {
  now: spin::Mutex<Option<Duration>>,
  factory_for: spin::Mutex<Option<String>>,
  has_threads: bool,
}

impl PlatformBoundary {
  fn new(now: Option<Duration>, has_threads: bool) -> Self {
    Self { now: spin::Mutex::new(now), factory_for: spin::Mutex::new(None), has_threads }
  }

  fn set_now(&self, now: Duration) {
    *self.now.lock() = Some(now);
  }
}

struct NamedFactory;

impl ThreadFactory for NamedFactory {
  fn spawn(&self, task: Box<dyn FnOnce() + Send>) {
    task();
  }
}

impl ShardBoundary for PlatformBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    *self.now.lock()
  }

  fn thread_factory(&self, system_name: &str) -> Option<Arc<dyn ThreadFactory>> {
    *self.factory_for.lock() = Some(String::from(system_name));
    self.has_threads.then(|| Arc::new(NamedFactory) as Arc<dyn ThreadFactory>)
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
  let boundary = Arc::new(PlatformBoundary::new(Some(Duration::from_secs(100)), false));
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
fn uptime_stays_zero_without_platform_time() {
  let boundary = Arc::new(PlatformBoundary::new(None, false));
  let system = ActorSystem::new("uptime", boundary);
  assert_eq!(system.uptime(), 0);
}

#[test]
fn the_thread_factory_is_the_one_the_boundary_gives_for_the_system_name() {
  let boundary = Arc::new(PlatformBoundary::new(None, true));
  let system = ActorSystem::new("threads", boundary.clone());
  assert_eq!(boundary.factory_for.lock().as_deref(), Some("threads"));
  let factory = system.thread_factory().expect("the boundary has threads");
  let ran = Arc::new(spin::Mutex::new(false));
  let flag = ran.clone();
  factory.spawn(Box::new(move || *flag.lock() = true));
  assert!(*ran.lock());
}

#[test]
fn a_boundary_without_threads_gives_no_thread_factory() {
  let boundary = Arc::new(PlatformBoundary::new(None, false));
  let system = ActorSystem::new("no-threads", boundary);
  assert!(system.thread_factory().is_none());
}
