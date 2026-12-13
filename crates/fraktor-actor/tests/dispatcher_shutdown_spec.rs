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

//! Ports `DispatcherShutdownSpec` (Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatcherShutdownSpec.scala`, #1513).
//!
//! The original counts the JVM's threads by name. The dispatchers here run
//! on executors whose threads the test made and can join, so a thread
//! counts as long as it has not finished (design doc §4.3 T8).

mod support {
  mod joined_threads_factory;

  pub(super) use joined_threads_factory::JoinedThreadsFactory;
}

use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_port::DispatcherExecutorFactory;
use fraktor_testkit::test_kit_extension::TestKitSettings;
use support::JoinedThreadsFactory;

fn pooled_system(name: &str, dispatchers: Dispatchers) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// Waits at most `max` for `condition`, driving the system's scheduler while
/// it waits (`TestKit.awaitCond`).
fn await_cond(system: &mut ActorSystem, max: Duration, mut condition: impl FnMut() -> bool) -> bool {
  let settings = TestKitSettings::from_system(system);
  let deadline = Instant::now() + settings.dilated(max);
  loop {
    if condition() {
      return true;
    }
    if Instant::now() >= deadline {
      return false;
    }
    system.run_until_idle();
    thread::sleep(settings.dilated(Duration::from_millis(10)));
  }
}

// "pekko dispatcher" should "eventually shutdown when used after system terminate"
#[test]
fn eventually_shutdown_when_used_after_system_terminate() {
  let factory = Arc::new(JoinedThreadsFactory::default());
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(
      DEFAULT_DISPATCHER_ID,
      Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>,
      Throughput::new(5),
    )
    .with_executor(
      INTERNAL_DISPATCHER_ID,
      Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>,
      Throughput::new(5),
    );
  let prefixes = ["DispatcherShutdownSpec-pekko.actor.default", "DispatcherShutdownSpec-pekko.actor.internal"];
  let thread_count = || factory.running(&prefixes);

  let mut system = pooled_system("DispatcherShutdownSpec", dispatchers);
  assert!(thread_count() > 0, "the system starts its default dispatcher's threads");

  system.close().expect("the system closes");
  let (done, finished) = mpsc::channel();
  system.execution_context().execute(Box::new(move || done.send("Done").unwrap()));
  let settings = TestKitSettings::from_system(&system);
  finished
    .recv_timeout(settings.dilated(Duration::from_secs(1)))
    .expect("a task runs on the dispatcher after the system terminated");

  assert!(await_cond(&mut system, Duration::from_secs(3), || thread_count() == 0), "threads left: {}", thread_count());
}
